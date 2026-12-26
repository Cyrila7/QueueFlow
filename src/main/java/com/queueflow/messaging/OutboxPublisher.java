package com.queueflow.messaging;

import java.util.List;
import com.queueflow.entity.OutboxEvent;
import com.queueflow.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH_SIZE = 50;
    private final OutboxRepository repository;
    private final JobProducer producer;
    private final TransactionTemplate transactions;

    public OutboxPublisher(OutboxRepository repository, JobProducer producer,
            PlatformTransactionManager manager) {
        this.repository = repository;
        this.producer = producer;
        transactions = new TransactionTemplate(manager);
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Scheduled(fixedDelayString = "${queueflow.outbox.poll-delay-ms:1000}")
    public void publishPending() {
        List<OutboxEvent> events = repository.findByPublishedFalseOrderByIdAsc(PageRequest.of(0, BATCH_SIZE));
        for (OutboxEvent event : events) {
            try {
                // Each event commits independently. A failure must not roll back earlier successful events.
                transactions.executeWithoutResult(transaction -> {
                    OutboxEvent current = repository.findByIdForUpdate(event.getId()).orElseThrow();
                    if (!current.isPublished()) {
                        switch (current.getDestination()) {
                            case MAIN -> producer.publish(current.getJobId());
                            case RETRY -> producer.publishRetry(current.getJobId(), current.getRetryAttempt());
                            case DLQ -> producer.publishDeadLetter(current.getJobId());
                        }
                        // publish() returns only after broker confirmation and routing verification.
                        current.markPublished();
                        repository.saveAndFlush(current);
                    }
                });
            } catch (RuntimeException exception) {
                log.error("Outbox event {} remains unpublished; will try again on the next poll",
                        event.getId(), exception);
            }
        }
    }
}
