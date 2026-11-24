package com.queueflow.messaging;

import java.util.concurrent.TimeUnit;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
public class JobProducer {
    public record JobSubmitted(Long jobId) {
    }

    private final RabbitTemplate rabbitTemplate;
    private final Queue jobsQueue;

    public JobProducer(RabbitTemplate rabbitTemplate, @Qualifier("jobsQueue") Queue jobsQueue) {
        this.rabbitTemplate = rabbitTemplate;
        this.jobsQueue = jobsQueue;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void publish(JobSubmitted event) {
        send(event.jobId(), jobsQueue.getName());
    }

    public void publishRetry(Long jobId, int completedAttempts) {
        if (completedAttempts < 1 || completedAttempts > 2) {
            throw new IllegalArgumentException("Retry requires one or two completed attempts");
        }
        int seconds = completedAttempts == 1 ? 2 : 4;
        send(jobId, jobsQueue.getName() + ".retry." + seconds + "s");
    }

    private void send(Long jobId, String queue) {
        CorrelationData correlation = new CorrelationData();
        rabbitTemplate.convertAndSend("", queue, jobId.toString(), message -> {
            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            return message;
        }, correlation);
        try {
            // A bounded confirmation wait is not a backoff delay.
            CorrelationData.Confirm confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
            if (!confirm.ack() || correlation.getReturned() != null) {
                throw new AmqpException("Publication rejected or unroutable: " + queue);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AmqpException("Publication interrupted", exception);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException exception) {
            throw new AmqpException("Publication not confirmed: " + queue, exception);
        }
    }
}
