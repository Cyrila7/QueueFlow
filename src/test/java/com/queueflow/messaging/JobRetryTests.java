package com.queueflow.messaging;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import com.queueflow.entity.Job;
import com.queueflow.entity.JobStatus;
import com.queueflow.entity.JobType;
import com.queueflow.repository.JobRepository;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.*;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"spring.rabbitmq.listener.simple.auto-startup=false",
        "queueflow.outbox.scheduling.enabled=false"})
class JobRetryTests {
    private static final String QUEUE = "queueflow.retry.test." + UUID.randomUUID();
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("queueflow.jobs.queue", () -> QUEUE);
    }
    @Autowired JobWorker worker;
    @Autowired JobProducer producer;
    @Autowired JobRepository repository;
    @Autowired RabbitTemplate rabbit;
    @Autowired PlatformTransactionManager manager;
    @Autowired @Qualifier("jobsQueue") Queue main;
    @Autowired @Qualifier("firstRetryQueue") Queue first;
    @Autowired @Qualifier("secondRetryQueue") Queue second;
    @MockitoBean JobProcessor processor;
    private Job job;
    private RabbitAdmin admin;

    @BeforeEach
    void setup() {
        admin = new RabbitAdmin(rabbit.getConnectionFactory());
        admin.declareQueue(main);
        admin.declareQueue(first);
        admin.declareQueue(second);
        job = repository.saveAndFlush(new Job(JobType.GENERATE_REPORT, "{}", UUID.randomUUID().toString()));
    }

    @AfterEach
    void cleanup() {
        repository.deleteById(job.getId());
        admin.deleteQueue(first.getName());
        admin.deleteQueue(second.getName());
        admin.deleteQueue(main.getName());
    }

    private Channel deliver() throws Exception {
        Channel channel = mock(Channel.class);
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(7);
        worker.process(job.getId().toString(), new Message(new byte[0], properties), channel);
        return channel;
    }

    private Job reload() {
        return repository.findById(job.getId()).orElseThrow();
    }

    @Test
    void retriesTwiceWithBrokerDelaysThenExhausts() throws Exception {
        doThrow(new TransientJobException("temporary")).when(processor).process(any());
        for (int attempt = 1; attempt <= 3; attempt++) {
            long start = System.nanoTime();
            Channel channel = deliver();
            if (attempt < 3) {
                verify(channel).basicAck(7, false);
            } else {
                verify(channel).basicNack(7, false, false);
            }
            assertThat(reload().getAttemptCount()).isEqualTo(attempt);
            if (attempt < 3) {
                assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
                assertThat(reload().getNextAttemptAt()).isNotNull();
                assertThat(rabbit.receiveAndConvert(QUEUE, attempt == 1 ? 4000 : 6000))
                        .isEqualTo(job.getId().toString());
                assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                        .isGreaterThanOrEqualTo(attempt == 1 ? 1900 : 3900);
            }
        }
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(reload().getNextAttemptAt()).isNull();
        deliver();
        verify(processor, times(3)).process(any());
    }

    @Test
    void transientFailureThenSuccess() throws Exception {
        doThrow(new TransientJobException("temporary")).doNothing().when(processor).process(any());
        deliver();
        assertThat(rabbit.receiveAndConvert(QUEUE, 4000)).isEqualTo(job.getId().toString());
        deliver();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(reload().getAttemptCount()).isEqualTo(2);
    }

    @Test
    void permanentFailureDoesNotRetry() throws Exception {
        doThrow(new IllegalArgumentException("invalid work")).when(processor).process(any());
        verify(deliver()).basicNack(7, false, false);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(reload().getAttemptCount()).isEqualTo(1);
        assertThat(rabbit.receive(QUEUE, 200)).isNull();
        assertThat(admin.getQueueInfo(first.getName()).getMessageCount()).isZero();
    }

    @Test
    void earlyDuplicateIsDelayedWithoutConsumingAttempt() throws Exception {
        job.setAttemptCount(1);
        job.setNextAttemptAt(Instant.now().plusSeconds(2));
        repository.saveAndFlush(job);
        verify(deliver()).basicAck(7, false);
        verifyNoInteractions(processor);
        assertThat(reload().getAttemptCount()).isEqualTo(1);
        assertThat(rabbit.receiveAndConvert(QUEUE, 4000)).isEqualTo(job.getId().toString());
        deliver();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    @Test
    void unroutableRetryKeepsOriginalAndCanResumeAfterRepair() throws Exception {
        admin.deleteQueue(first.getName());
        doThrow(new TransientJobException("temporary")).doNothing().when(processor).process(any());
        Channel failed = deliver();
        verify(failed).basicNack(7, false, true);
        verify(failed, never()).basicAck(anyLong(), anyBoolean());
        assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(reload().getAttemptCount()).isEqualTo(1);
        admin.declareQueue(first);
        // Redelivery must either delay again or claim the due attempt; neither may discard the job.
        deliver();
        if (reload().getStatus() == JobStatus.PENDING) {
            assertThat(rabbit.receiveAndConvert(QUEUE, 4000)).isEqualTo(job.getId().toString());
            deliver();
        }
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    @Test
    void concurrentDuplicatesOnlyRunOneAttempt() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return null;
        }).when(processor).process(any());
        try (java.util.concurrent.ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Channel> active = executor.submit(this::deliver);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            try {
                verify(deliver()).basicAck(7, false);
            } finally {
                release.countDown();
            }
            active.get(5, TimeUnit.SECONDS);
        }
        verify(processor, times(1)).process(any());
        assertThat(reload().getAttemptCount()).isEqualTo(1);
    }

    @Test
    void attemptLimitAndTerminalMessagesDoNotRunWork() throws Exception {
        job.setAttemptCount(3);
        repository.saveAndFlush(job);
        deliver();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
        deliver();
        verifyNoInteractions(processor);
    }

    @Test
    void ackFailureDoesNotRepeatWorkOrScheduleRetry() throws Exception {
        Channel channel = mock(Channel.class);
        doThrow(new java.io.IOException("ack lost")).when(channel).basicAck(7, false);
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(7);
        assertThatThrownBy(() -> worker.process(job.getId().toString(),
                new Message(new byte[0], properties), channel)).isInstanceOf(java.io.IOException.class);
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
        deliver();
        verify(processor, times(1)).process(any());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }
}
