package com.queueflow.messaging;

import java.util.List;
import java.util.UUID;
import com.queueflow.dto.CreateJobRequest;
import com.queueflow.entity.Job;
import com.queueflow.entity.JobStatus;
import com.queueflow.entity.JobType;
import com.queueflow.entity.OutboxEvent;
import com.queueflow.repository.JobRepository;
import com.queueflow.repository.OutboxRepository;
import com.queueflow.service.JobService;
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
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"queueflow.outbox.scheduling.enabled=false",
        "spring.rabbitmq.listener.simple.auto-startup=false"})
class OutboxTests {
    private static final String QUEUE = "queueflow.outbox.test." + UUID.randomUUID();
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("queueflow.jobs.queue", () -> QUEUE);
    }
    @Autowired jakarta.persistence.EntityManager entityManager;
    @Autowired JobService service;
    @Autowired JobRepository jobs;
    @MockitoSpyBean OutboxRepository outbox;
    @MockitoSpyBean JobProducer producer;
    @MockitoBean JobProcessor processor;
    @Autowired OutboxPublisher publisher;
    @Autowired JobWorker worker;
    @Autowired RabbitTemplate rabbit;
    @Autowired PlatformTransactionManager manager;
    @Autowired @Qualifier("jobsQueue") Queue queue;
    private final String key = UUID.randomUUID().toString();

    @BeforeEach
    void setup() {
        new RabbitAdmin(rabbit.getConnectionFactory()).declareQueue(queue);
    }

    @AfterEach
    void cleanup() {
        jobs.findByIdempotencyKey(key).ifPresent(job -> {
            outbox.findByJobId(job.getId()).ifPresent(outbox::delete);
            jobs.delete(job);
        });
        new RabbitAdmin(rabbit.getConnectionFactory()).deleteQueue(QUEUE);
    }

    private Long submit() {
        return service.submitJob(new CreateJobRequest(JobType.GENERATE_REPORT, "{}", key)).job().id();
    }

    private OutboxEvent event(Long id) {
        return outbox.findByJobId(id).orElseThrow();
    }

    private void publishOnlyThisJob(Long id) {
        // Restrict the poll fixture so tests never publish unrelated developer events.
        doAnswer(invocation -> outbox.findByJobId(id).filter(event -> !event.isPublished())
                .map(List::of).orElseGet(List::of))
                .when(outbox).findByPublishedFalseOrderByIdAsc(any());
        publisher.publishPending();
    }

    @Test
    void commitsJobAndOutboxTogetherAndDoesNotPublishImmediately() {
        Long id = submit();
        assertThat(jobs.findById(id)).isPresent();
        OutboxEvent event = event(id);
        assertThat(event.getId()).isPositive();
        assertThat(event.getCreatedAt()).isNotNull();
        assertThat(event.isPublished()).isFalse();
        assertThat(event.getPublishedAt()).isNull();
        verify(producer, never()).publish(anyLong());
    }

    @Test
    void failureSavingOutboxRollsBackJobAndEvent() {
        doAnswer(invocation -> {
            OutboxEvent event = invocation.getArgument(0);
            entityManager.persist(event);
            entityManager.flush();
            throw new IllegalStateException("fail after outbox insert");
        }).when(outbox).saveAndFlush(any(OutboxEvent.class));
        assertThatThrownBy(this::submit).isInstanceOf(IllegalStateException.class);
        assertThat(jobs.findByIdempotencyKey(key)).isEmpty();
        // The event's unique job ID is not known externally; capture it from the attempted save.
        org.mockito.ArgumentCaptor<OutboxEvent> capture = org.mockito.ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox).saveAndFlush(capture.capture());
        assertThat(outbox.findByJobId(capture.getValue().getJobId())).isEmpty();
    }

    @Test
    void explicitRollbackPersistsNeitherRecord() {
        TransactionTemplate transaction = new TransactionTemplate(manager);
        Long id = transaction.execute(status -> {
            Job job = jobs.saveAndFlush(new Job(JobType.GENERATE_REPORT, "{}", key));
            outbox.saveAndFlush(new OutboxEvent(job.getId()));
            status.setRollbackOnly();
            return job.getId();
        });
        assertThat(jobs.findById(id)).isEmpty();
        assertThat(outbox.findByJobId(id)).isEmpty();
    }

    @Test
    void duplicateSubmissionKeepsTheSameOutboxEvent() {
        Long id = submit();
        Long eventId = event(id).getId();
        JobService.Submission duplicate = service.submitJob(
                new CreateJobRequest(JobType.GENERATE_REPORT, "{}", key));
        assertThat(duplicate.created()).isFalse();
        assertThat(duplicate.job().id()).isEqualTo(id);
        assertThat(event(id).getId()).isEqualTo(eventId);
        assertThatThrownBy(() -> service.submitJob(
                new CreateJobRequest(JobType.GENERATE_REPORT, "different", key)))
                .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
        assertThat(event(id).getId()).isEqualTo(eventId);
    }

    @Test
    void confirmedPublicationMarksEventAndDoesNotPublishAgain() {
        Long id = submit();
        publishOnlyThisJob(id);
        assertThat(rabbit.receiveAndConvert(QUEUE, 3000)).isEqualTo(id.toString());
        assertThat(event(id).isPublished()).isTrue();
        assertThat(event(id).getPublishedAt()).isNotNull();
        publisher.publishPending();
        assertThat(rabbit.receive(QUEUE, 200)).isNull();
        verify(producer, times(1)).publish(id);
    }

    @Test
    void failedPublishRemainsUnpublishedAndNextPollSucceeds() {
        Long id = submit();
        doThrow(new AmqpException("broker unavailable")).doCallRealMethod().when(producer).publish(id);
        publishOnlyThisJob(id);
        assertThat(event(id).isPublished()).isFalse();
        assertThat(event(id).getPublishedAt()).isNull();
        publisher.publishPending();
        assertThat(event(id).isPublished()).isTrue();
        assertThat(rabbit.receiveAndConvert(QUEUE, 3000)).isEqualTo(id.toString());
    }

    @Test
    void lostDatabaseMarkRepublishesButWorkerDoesNotRepeatCompletedWork() throws Exception {
        Long id = submit();
        doThrow(new IllegalStateException("database mark failed"))
                .when(outbox).saveAndFlush(any(OutboxEvent.class));
        publishOnlyThisJob(id);
        assertThat(event(id).isPublished()).isFalse();
        String first = (String) rabbit.receiveAndConvert(QUEUE, 3000);
        reset(outbox);
        publishOnlyThisJob(id);
        String second = (String) rabbit.receiveAndConvert(QUEUE, 3000);
        assertThat(first).isEqualTo(id.toString());
        assertThat(second).isEqualTo(first);
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(7);
        worker.process(first, new Message(new byte[0], properties), mock(Channel.class));
        worker.process(second, new Message(new byte[0], properties), mock(Channel.class));
        assertThat(jobs.findById(id).orElseThrow().getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(jobs.findById(id).orElseThrow().getAttemptCount()).isEqualTo(1);
        verify(processor, times(1)).process(any(Job.class));
    }

    @Test
    void repositoryQueryIsBoundedAndOrdered() {
        submit();
        List<OutboxEvent> batch = outbox.findByPublishedFalseOrderByIdAsc(PageRequest.of(0, 1));
        assertThat(batch).hasSize(1);
        assertThat(batch).allMatch(event -> !event.isPublished());
    }
}
