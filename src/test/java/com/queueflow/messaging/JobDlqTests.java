package com.queueflow.messaging;

import java.io.IOException;
import java.util.UUID;
import com.queueflow.entity.Job;
import com.queueflow.entity.JobStatus;
import com.queueflow.entity.JobType;
import com.queueflow.repository.JobRepository;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.*;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"spring.rabbitmq.listener.simple.auto-startup=false",
        "queueflow.outbox.scheduling.enabled=false"})
class JobDlqTests {
    private static final String BASE = "queueflow.dlq.test." + UUID.randomUUID();
    private static final String INGRESS = BASE + ".delivery";
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("queueflow.jobs.queue", () -> BASE);
    }
    @Autowired org.springframework.context.ApplicationContext context;
    @Autowired JobWorker worker;
    @Autowired JobRepository repository;
    @Autowired RabbitTemplate rabbit;
    @MockitoBean JobProcessor processor;
    private Job job;
    private RabbitAdmin admin;

    @BeforeEach
    void setup() {
        admin = new RabbitAdmin(rabbit.getConnectionFactory());
        admin.setApplicationContext(context);
        admin.initialize();
        // Fresh isolated fixture only: existing application queue arguments are never changed.
        admin.declareQueue(QueueBuilder.durable(INGRESS)
                .deadLetterExchange(BASE + ".dlx").deadLetterRoutingKey(BASE).build());
        job = repository.saveAndFlush(new Job(JobType.GENERATE_REPORT, "{}", UUID.randomUUID().toString()));
    }

    @AfterEach
    void cleanup() {
        repository.deleteById(job.getId());
        for (String name : new String[]{INGRESS, BASE, BASE + ".retry.2s", BASE + ".retry.4s", BASE + ".dlq"}) {
            admin.deleteQueue(name); // Only this class's UUID-named test resources.
        }
        admin.deleteExchange(BASE + ".dlx");
    }

    private void deliverFromBroker() throws Exception {
        try (org.springframework.amqp.rabbit.connection.Connection connection =
                     rabbit.getConnectionFactory().createConnection()) {
            Channel channel = connection.createChannel(false);
            try {
                channel.confirmSelect();
                channel.basicPublish("", INGRESS, com.rabbitmq.client.MessageProperties.PERSISTENT_TEXT_PLAIN,
                        job.getId().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                channel.waitForConfirmsOrDie(5000);
                GetResponse response = channel.basicGet(INGRESS, false);
                assertThat(response).isNotNull();
                MessageProperties properties = new MessageProperties();
                properties.setDeliveryTag(response.getEnvelope().getDeliveryTag());
                worker.process(new String(response.getBody(), java.nio.charset.StandardCharsets.UTF_8),
                        new Message(response.getBody(), properties), channel);
                channel.queueDeclarePassive(INGRESS);
            } finally {
                channel.close();
            }
        }
    }

    private Job reload() {
        return repository.findById(job.getId()).orElseThrow();
    }

    private void assertDeadLetter() {
        Message dead = rabbit.receive(BASE + ".dlq", 3000);
        assertThat(dead).isNotNull();
        assertThat(new String(dead.getBody(), java.nio.charset.StandardCharsets.UTF_8))
                .isEqualTo(job.getId().toString());
        assertThat(dead.getMessageProperties().getHeaders()).containsKey("x-death");
        assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
    }

    @Test
    void successAndCompletedDuplicatesDoNotEnterDlq() throws Exception {
        deliverFromBroker();
        assertThat(reload().getStatus()).isEqualTo(JobStatus.COMPLETED);
        deliverFromBroker();
        verify(processor, times(1)).process(any());
        assertThat(rabbit.receive(BASE + ".dlq", 200)).isNull();
    }

    @Test
    void permanentFailureEntersDlqWithoutRetry() throws Exception {
        doThrow(new IllegalArgumentException("permanent")).when(processor).process(any());
        deliverFromBroker();
        assertDeadLetter();
        assertThat(reload().getAttemptCount()).isEqualTo(1);
        assertThat(admin.getQueueInfo(BASE + ".retry.2s").getMessageCount()).isZero();
    }

    @Test
    void transientFailuresRetryThenEnterDlqOnThirdAttempt() throws Exception {
        doThrow(new TransientJobException("temporary")).when(processor).process(any());
        for (int attempt = 1; attempt <= 3; attempt++) {
            deliverFromBroker();
            assertThat(reload().getAttemptCount()).isEqualTo(attempt);
            if (attempt < 3) {
                assertThat(rabbit.receive(BASE + ".dlq", 100)).isNull();
                assertThat(reload().getStatus()).isEqualTo(JobStatus.PENDING);
                assertThat(rabbit.receiveAndConvert(BASE, attempt == 1 ? 4000 : 6000))
                        .isEqualTo(job.getId().toString());
            }
        }
        assertDeadLetter();
    }

    @Test
    void alreadyFailedDeliveryIsDeadLetteredWithoutWork() throws Exception {
        job.setStatus(JobStatus.FAILED);
        job.setAttemptCount(1);
        repository.saveAndFlush(job);
        deliverFromBroker();
        assertDeadLetter();
        verifyNoInteractions(processor);
    }

    @Test
    void persistedAttemptLimitIsDeadLetteredWithoutAnotherAttempt() throws Exception {
        job.setAttemptCount(3);
        repository.saveAndFlush(job);
        deliverFromBroker();
        assertDeadLetter();
        verifyNoInteractions(processor);
        assertThat(reload().getAttemptCount()).isEqualTo(3);
    }

    @Test
    void failedNackCanBeRedeliveredAndStillReachDlq() throws Exception {
        doThrow(new IllegalArgumentException("permanent")).when(processor).process(any());
        Channel channel = mock(Channel.class);
        doAnswer(invocation -> {
            assertThat(reload().getStatus()).isEqualTo(JobStatus.FAILED);
            throw new IOException("nack lost");
        }).when(channel).basicNack(7, false, false);
        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(7);
        assertThatThrownBy(() -> worker.process(job.getId().toString(),
                new Message(new byte[0], properties), channel)).isInstanceOf(IOException.class);
        deliverFromBroker();
        assertDeadLetter();
        verify(processor, times(1)).process(any());
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(7, false, true);
    }
}
