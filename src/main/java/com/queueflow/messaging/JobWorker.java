package com.queueflow.messaging;

import java.io.IOException;
import java.time.Instant;
import com.queueflow.entity.Job;
import com.queueflow.entity.JobStatus;
import com.queueflow.repository.JobRepository;
import com.queueflow.service.JobRecoveryService;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class JobWorker {
    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);
    private final JobRepository repository;
    private final JobProducer producer;
    private final JobRecoveryService recovery;
    private final JobProcessor processor;
    private final RabbitListenerEndpointRegistry listeners;
    private final TransactionTemplate transactions;

    public JobWorker(JobRepository repository, PlatformTransactionManager manager,
            JobProducer producer, JobProcessor processor, RabbitListenerEndpointRegistry listeners,
            JobRecoveryService recovery) {
        this.repository = repository;
        this.recovery = recovery;
        this.producer = producer;
        this.processor = processor;
        this.listeners = listeners;
        transactions = new TransactionTemplate(manager);
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @RabbitListener(id = "jobWorker", queues = "${queueflow.jobs.queue:queueflow.jobs}", ackMode = "MANUAL")
    public void process(String jobId, Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        Long id;
        try {
            id = Long.valueOf(jobId);
        } catch (NumberFormatException exception) {
            log.error("Discarding malformed job ID {}", jobId);
            channel.basicReject(tag, false);
            return;
        }
        boolean deadLetter = false;
        try {
            Job job = transactions.execute(transaction -> claim(id));
            if (job != null) {
                if (job.getStatus() == JobStatus.FAILED) {
                    deadLetter = true;
                } else if (job.getStatus() == JobStatus.PENDING) {
                    // Never discard an early delivery: replace it with a confirmed delayed message.
                    producer.publishRetry(id, job.getAttemptCount());
                } else {
                    deadLetter = runAttempt(job);
                }
            }
        } catch (RuntimeException exception) {
            // Keep the original delivery and pause instead of hot-looping on an infrastructure outage.
            log.error("Infrastructure failure for job {}; requeueing and pausing jobWorker. Restart after repair.",
                    id, exception);
            channel.basicNack(tag, false, true);
            listeners.getListenerContainer("jobWorker").stop(() -> log.warn("jobWorker paused"));
            return;
        }
        // Keep ack outside the processing catch: an ack failure must not schedule another retry.
        if (deadLetter) {
            // FAILED is committed before rejection; RabbitMQ routes this delivery to the DLQ.
            channel.basicNack(tag, false, false);
        } else {
            channel.basicAck(tag, false);
        }
    }

    private Job claim(Long id) {
        Job job = repository.findByIdForUpdate(id).orElse(null);
        if (job != null && job.getStatus() == JobStatus.FAILED) {
            return job; // A redelivered failure still needs to reach the DLQ.
        }
        if (job != null && job.getStatus() == JobStatus.PROCESSING) {
            recovery.recoverIfExpired(job, Instant.now());
            return null; // Commit a durable replacement before acknowledging an expired delivery.
        }
        if (job == null || job.getStatus() != JobStatus.PENDING) {
            return null;
        }
        if (job.getAttemptCount() >= 3) {
            job.setStatus(JobStatus.FAILED);
            job.setProcessingStartedAt(null);
            job.setNextAttemptAt(null);
            repository.saveAndFlush(job);
            return job;
        }
        if (job.getNextAttemptAt() != null && Instant.now().isBefore(job.getNextAttemptAt())) {
            return job;
        }
        job.setAttemptCount(job.getAttemptCount() + 1);
        job.setStatus(JobStatus.PROCESSING);
        job.setProcessingStartedAt(Instant.now());
        job.setNextAttemptAt(null);
        return repository.saveAndFlush(job);
    }

    private boolean runAttempt(Job job) {
        RuntimeException failure = null;
        try {
            // Only work exceptions are classified as permanent or transient.
            processor.process(job);
        } catch (RuntimeException exception) {
            failure = exception;
        }
        RuntimeException workFailure = failure;
        AttemptOutcome outcome = transactions.execute(transaction -> {
            Job current = repository.findByIdForUpdate(job.getId()).orElseThrow();
            // Fence old workers: only the current PROCESSING attempt may commit a result.
            if (current.getStatus() != JobStatus.PROCESSING
                    || current.getAttemptCount() != job.getAttemptCount()) {
                return AttemptOutcome.STALE;
            }
            if (recovery.recoverIfExpired(current, Instant.now())) {
                // The scanner has not run yet: persist recovery before ACKing this delivery.
                return AttemptOutcome.RECOVERED;
            }
            boolean retry = workFailure instanceof TransientJobException && current.getAttemptCount() < 3;
            current.setStatus(workFailure == null ? JobStatus.COMPLETED
                    : retry ? JobStatus.PENDING : JobStatus.FAILED);
            current.setProcessingStartedAt(null);
            current.setNextAttemptAt(retry
                    ? Instant.now().plusSeconds(current.getAttemptCount() == 1 ? 2 : 4) : null);
            repository.saveAndFlush(current);
            return retry ? AttemptOutcome.RETRY : workFailure == null
                    ? AttemptOutcome.COMPLETED : AttemptOutcome.FAILED;
        });
        if (outcome == AttemptOutcome.RETRY) {
            producer.publishRetry(job.getId(), job.getAttemptCount());
        }
        return outcome == AttemptOutcome.FAILED;
    }

    private enum AttemptOutcome {
        COMPLETED, RETRY, FAILED, STALE, RECOVERED
    }
}
