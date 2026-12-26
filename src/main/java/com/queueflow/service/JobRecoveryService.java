package com.queueflow.service;

import java.time.Instant;
import java.util.List;
import com.queueflow.entity.Job;
import com.queueflow.entity.JobStatus;
import com.queueflow.entity.OutboxDestination;
import com.queueflow.entity.OutboxEvent;
import com.queueflow.repository.JobRepository;
import com.queueflow.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class JobRecoveryService {
    private static final Logger log = LoggerFactory.getLogger(JobRecoveryService.class);
    private final JobRepository jobs;
    private final OutboxRepository outbox;
    private final long timeoutSeconds;
    private final TransactionTemplate transactions;

    public JobRecoveryService(JobRepository jobs, OutboxRepository outbox,
            PlatformTransactionManager manager,
            @Value("${queueflow.recovery.processing-timeout-seconds:60}") long timeoutSeconds) {
        if (timeoutSeconds < 1) {
            throw new IllegalArgumentException("Processing timeout must be positive");
        }
        this.jobs = jobs;
        this.outbox = outbox;
        this.timeoutSeconds = timeoutSeconds;
        transactions = new TransactionTemplate(manager);
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Scheduled(fixedDelayString = "${queueflow.recovery.poll-delay-ms:5000}")
    public void recoverExpiredJobs() {
        List<Long> ids = jobs.findExpiredProcessingIds(Instant.now().minusSeconds(timeoutSeconds),
                PageRequest.of(0, 50));
        for (Long id : ids) {
            try {
                transactions.executeWithoutResult(transaction -> jobs.findByIdForUpdate(id)
                        .ifPresent(job -> recoverIfExpired(job, Instant.now())));
            } catch (RuntimeException exception) {
                log.error("Recovery failed for job {}; will retry on the next scan", id, exception);
            }
        }
    }

    public boolean isExpired(Job job, Instant now) {
        // Legacy PROCESSING rows use their last update until processingStartedAt is populated.
        Instant started = job.getProcessingStartedAt() != null
                ? job.getProcessingStartedAt() : job.getUpdatedAt();
        return job.getStatus() == JobStatus.PROCESSING && started != null
                && !started.plusSeconds(timeoutSeconds).isAfter(now);
    }

    // Caller must hold the job row lock. MANDATORY prevents recovery outside a transaction.
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean recoverIfExpired(Job job, Instant now) {
        if (!isExpired(job, now)) {
            return false;
        }
        boolean retry = job.getAttemptCount() < 3;
        job.setStatus(retry ? JobStatus.PENDING : JobStatus.FAILED);
        job.setProcessingStartedAt(null);
        job.setNextAttemptAt(retry ? now.plusSeconds(job.getAttemptCount() <= 1 ? 2 : 4) : null);
        // Lock order is always job then outbox. Publishers lock only outbox.
        OutboxEvent event = outbox.findByJobIdForUpdate(job.getId())
                .orElseGet(() -> new OutboxEvent(job.getId()));
        event.rearm(retry ? OutboxDestination.RETRY : OutboxDestination.DLQ,
                retry ? Math.max(1, job.getAttemptCount()) : null);
        outbox.saveAndFlush(event);
        jobs.saveAndFlush(job);
        log.warn("Recovered expired job {} after {} attempts as {}", job.getId(), job.getAttemptCount(),
                job.getStatus());
        return true;
    }
}
