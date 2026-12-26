package com.queueflow.messaging;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import com.queueflow.entity.*;
import com.queueflow.repository.JobRepository;
import com.queueflow.repository.OutboxRepository;
import com.queueflow.service.JobRecoveryService;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.*;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.*;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"queueflow.outbox.scheduling.enabled=false",
        "spring.rabbitmq.listener.simple.auto-startup=false"})
class JobRecoveryTests {
    private static final String QUEUE = "queueflow.recovery.test." + UUID.randomUUID();
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("queueflow.jobs.queue", () -> QUEUE);
    }
    @MockitoSpyBean JobRepository jobs;
    @MockitoSpyBean OutboxRepository outbox;
    @MockitoSpyBean JobProducer producer;
    @MockitoBean JobProcessor processor;
    @Autowired JobWorker worker;
    @Autowired JobRecoveryService recovery;
    @Autowired OutboxPublisher publisher;
    @Autowired PlatformTransactionManager manager;
    @Autowired RabbitTemplate rabbit;
    @Autowired org.springframework.context.ApplicationContext context;
    @Autowired JdbcTemplate jdbc;
    private Job job;
    private RabbitAdmin admin;

    @BeforeEach
    void setup() {
        admin = new RabbitAdmin(rabbit.getConnectionFactory());
        admin.setApplicationContext(context);
        admin.initialize();
        job = jobs.saveAndFlush(new Job(JobType.GENERATE_REPORT, "{}", UUID.randomUUID().toString()));
    }

    @AfterEach
    void cleanup() {
        outbox.findByJobId(job.getId()).ifPresent(outbox::delete);
        jobs.deleteById(job.getId());
        for (String name : new String[]{QUEUE, QUEUE + ".retry.2s", QUEUE + ".retry.4s", QUEUE + ".dlq"}) {
            admin.deleteQueue(name);
        }
        admin.deleteExchange(QUEUE + ".dlx");
    }

    private Job reload() { return jobs.findById(job.getId()).orElseThrow(); }
    private OutboxEvent event() { return outbox.findByJobId(job.getId()).orElseThrow(); }

    private void processing(int attempts, Instant started) {
        Job current = reload();
        current.setStatus(JobStatus.PROCESSING);
        current.setAttemptCount(attempts);
        current.setProcessingStartedAt(started);
        jobs.saveAndFlush(current);
    }

    private void scan() {
        // Never recover unrelated developer jobs during tests.
        doReturn(List.of(job.getId())).when(jobs).findExpiredProcessingIds(any(), any());
        recovery.recoverExpiredJobs();
    }

    private void publish() {
        doAnswer(invocation -> outbox.findByJobId(job.getId()).filter(e -> !e.isPublished())
                .map(List::of).orElseGet(List::of))
                .when(outbox).findByPublishedFalseOrderByIdAsc(any());
        publisher.publishPending();
    }

    private void deliver(Channel channel) throws Exception {
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(7);
        worker.process(job.getId().toString(), new Message(new byte[0], properties), channel);
    }

    @Test
    void claimRecordsStartAndSuccessfulCompletionClearsIt() throws Exception {
        doAnswer(invocation -> {
            assertThat(reload().getStatus()).isEqualTo(JobStatus.PROCESSING);
            assertThat(reload().getProcessingStartedAt()).isNotNull();
            return null;
        }).when(processor).process(any());
        deliver(mock(Channel.class));
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(reload().getProcessingStartedAt()).isNull();
    }

    @Test
    void expiredLegacyJobCreatesOutboxAndRetriesAfterTwoSeconds() throws Exception {
        processing(1, Instant.now().minusSeconds(61));
        scan();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(reload().getAttemptCount()).isEqualTo(1);
        assertThat(reload().getProcessingStartedAt()).isNull();
        assertThat(reload().getNextAttemptAt()).isNotNull();
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.RETRY);
        assertThat(event().getRetryAttempt()).isEqualTo(1);
        Long eventId = event().getId();
        scan();
        assertThat(event().getId()).isEqualTo(eventId);
        publish();
        assertThat(rabbit.receiveAndConvert(QUEUE, 4000)).isEqualTo(job.getId().toString());
        deliver(mock(Channel.class));
        assertThat(reload().getAttemptCount()).isEqualTo(2);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    @Test
    void secondExpiredAttemptUsesFourSecondQueue() {
        processing(2, Instant.now().minusSeconds(61));
        scan();
        assertThat(event().getRetryAttempt()).isEqualTo(2);
        publish();
        assertThat(rabbit.receiveAndConvert(QUEUE, 1000)).isNull();
        assertThat(rabbit.receiveAndConvert(QUEUE, 5000)).isEqualTo(job.getId().toString());
        assertThat(reload().getAttemptCount()).isEqualTo(2);
    }

    @Test
    void exhaustedRecoveryCommitsFailureAndPublishesConfirmedDlqMessage() {
        processing(3, Instant.now().minusSeconds(61));
        scan();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(reload().getAttemptCount()).isEqualTo(3);
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.DLQ);
        publish();
        assertThat(rabbit.receiveAndConvert(QUEUE + ".dlq", 3000)).isEqualTo(job.getId().toString());
        assertThat(event().isPublished()).isTrue();
        verifyNoInteractions(processor);
    }

    @Test
    void timeoutBoundaryAndFreshRowsAreRecheckedUnderLock() {
        Instant now = Instant.now();
        processing(1, now.minusSeconds(60));
        Job current = reload();
        assertThat(recovery.isExpired(current, now.minusMillis(1))).isFalse();
        assertThat(recovery.isExpired(current, now.plusMillis(1))).isTrue();
        processing(1, now);
        scan(); // Candidate intentionally selected, but locked recheck must skip it.
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(outbox.findByJobId(job.getId())).isEmpty();
        current = reload();
        current.setStatus(JobStatus.COMPLETED);
        jobs.saveAndFlush(current);
        scan();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    @Test
    void oldProcessingRowsWithoutTimestampUseUpdatedAt() {
        processing(1, null);
        jdbc.update("update jobs set updated_at = ? where id = ?",
                java.sql.Timestamp.from(Instant.now().minusSeconds(61)), job.getId());
        assertThat(jobs.findExpiredProcessingIds(Instant.now().minusSeconds(60),
                org.springframework.data.domain.PageRequest.of(0, 50))).contains(job.getId());
        scan();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
    }

    @Test
    void expiredWorkerBeforeScanPersistsReplacementBeforeAck() throws Exception {
        doAnswer(invocation -> {
            processing(1, Instant.now().minusSeconds(61));
            return null;
        }).when(processor).process(any());
        Channel channel = mock(Channel.class);
        doAnswer(invocation -> {
            assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
            assertThat(event().isPublished()).isFalse();
            assertThat(event().getDestination()).isEqualTo(OutboxDestination.RETRY);
            return null;
        }).when(channel).basicAck(7, false);
        deliver(channel);
        verify(channel).basicAck(7, false);
        verify(producer, never()).publishRetry(anyLong(), anyInt());
    }

    @Test
    void lateWorkerAfterRecoveryKeepsTheExistingDurableReplacement() throws Exception {
        doAnswer(invocation -> {
            processing(1, Instant.now().minusSeconds(61));
            scan();
            return null;
        }).when(processor).process(any());
        Channel channel = mock(Channel.class);
        deliver(channel);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.RETRY);
        verify(outbox, times(1)).saveAndFlush(any(OutboxEvent.class));
        verify(channel).basicAck(7, false);
        verify(producer, never()).publishRetry(anyLong(), anyInt());
    }

    @Test
    void expiredProcessingRedeliveryCreatesReplacementBeforeAck() throws Exception {
        processing(1, Instant.now().minusSeconds(61));
        Channel channel = mock(Channel.class);
        deliver(channel);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(event().isPublished()).isFalse();
        verifyNoInteractions(processor);
        verify(channel).basicAck(7, false);
    }

    @Test
    void publishedOutboxRowIsRearmedWithoutLosingItsIdentity() {
        OutboxEvent original = new OutboxEvent(job.getId());
        original.markPublished();
        outbox.saveAndFlush(original);
        processing(1, Instant.now().minusSeconds(61));
        scan();
        assertThat(event().getId()).isEqualTo(original.getId());
        assertThat(event().isPublished()).isFalse();
        assertThat(event().getPublishedAt()).isNull();
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.RETRY);
    }

    @Test
    void staleSuccessCannotOverwriteNewerProcessingAttempt() throws Exception {
        doAnswer(invocation -> {
            processing(1, Instant.now().minusSeconds(61));
            scan();
            processing(2, Instant.now());
            return null;
        }).when(processor).process(any());
        deliver(mock(Channel.class));
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PROCESSING);
        assertThat(reload().getAttemptCount()).isEqualTo(2);
        verify(producer, never()).publishRetry(anyLong(), anyInt());
    }

    @Test
    void staleFailureCannotOverwriteNewerCompletedAttempt() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                processing(1, Instant.now().minusSeconds(61));
                scan();
                Job current = reload();
                current.setNextAttemptAt(null);
                jobs.saveAndFlush(current);
                deliver(mock(Channel.class));
                throw new TransientJobException("old attempt failed late");
            }
            return null;
        }).when(processor).process(any());
        deliver(mock(Channel.class));
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(reload().getAttemptCount()).isEqualTo(2);
        verify(producer, never()).publishRetry(anyLong(), anyInt());
    }

    @Test
    void recoveryFailureRollsBackAndOriginalDeliveryIsRequeued() throws Exception {
        doAnswer(invocation -> {
            processing(1, Instant.now().minusSeconds(61));
            return null;
        }).when(processor).process(any());
        doThrow(new IllegalStateException("database failure")).when(outbox).saveAndFlush(any(OutboxEvent.class));
        Channel channel = mock(Channel.class);
        deliver(channel);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PROCESSING);
        verify(channel).basicNack(7, false, true);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        reset(outbox);
        scan();
        assertThat(event().isPublished()).isFalse();
    }

    @Test
    void failedRecoveryPublicationSurvivesUntilLaterPoll() {
        processing(1, Instant.now().minusSeconds(61));
        scan();
        doThrow(new AmqpException("broker down")).doCallRealMethod().when(producer).publishRetry(job.getId(), 1);
        publish();
        assertThat(event().isPublished()).isFalse();
        publish();
        assertThat(event().isPublished()).isTrue();
        assertThat(rabbit.receiveAndConvert(QUEUE, 4000)).isEqualTo(job.getId().toString());
    }

    @Test
    void concurrentScansOnlyRearmOnce() throws Exception {
        processing(1, Instant.now().minusSeconds(61));
        doReturn(List.of(job.getId())).when(jobs).findExpiredProcessingIds(any(), any());
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<?> first = executor.submit(recovery::recoverExpiredJobs);
            Future<?> second = executor.submit(recovery::recoverExpiredJobs);
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        }
        verify(outbox, times(1)).saveAndFlush(any(OutboxEvent.class));
        assertThat(reload().getAttemptCount()).isEqualTo(1);
    }

    @Test
    void publisherCannotEraseRecoveryRearming() throws Exception {
        OutboxEvent initial = outbox.saveAndFlush(new OutboxEvent(job.getId()));
        processing(1, Instant.now().minusSeconds(61));
        CountDownLatch publishing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            publishing.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return null; // Isolate the database lock race from network timing.
        }).when(producer).publish(job.getId());
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<?> publishingTask = executor.submit(this::publish);
            assertThat(publishing.await(5, TimeUnit.SECONDS)).isTrue();
            Future<?> recoveryTask = executor.submit(this::scan);
            try {
                assertThatThrownBy(() -> recoveryTask.get(200, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
            } finally {
                release.countDown();
            }
            publishingTask.get(5, TimeUnit.SECONDS);
            recoveryTask.get(5, TimeUnit.SECONDS);
        }
        assertThat(event().getId()).isEqualTo(initial.getId());
        assertThat(event().isPublished()).isFalse();
        assertThat(event().getPublishedAt()).isNull();
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.RETRY);
    }

    @Test
    void exhaustedWorkerFinishingBeforeScanQueuesDurableDlqBeforeAck() throws Exception {
        processing(2, Instant.now());
        Job pending = reload();
        pending.setStatus(JobStatus.PENDING);
        jobs.saveAndFlush(pending);
        doAnswer(invocation -> {
            processing(3, Instant.now().minusSeconds(61));
            return null;
        }).when(processor).process(any());
        Channel channel = mock(Channel.class);
        deliver(channel);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(event().getDestination()).isEqualTo(OutboxDestination.DLQ);
        verify(channel).basicAck(7, false);
        publish();
        assertThat(rabbit.receiveAndConvert(QUEUE + ".dlq", 3000)).isEqualTo(job.getId().toString());
    }
}
