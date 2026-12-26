package com.queueflow.entity;

import java.time.Instant;
import jakarta.persistence.*;

@Entity
@Table(name = "outbox_events", indexes = @Index(name = "idx_outbox_unpublished", columnList = "published,id"))
public class OutboxEvent {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, updatable = false)
    private Long jobId;

    @Column(nullable = false)
    private boolean published = false;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    private Instant publishedAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    @org.hibernate.annotations.ColumnDefault("'MAIN'")
    private OutboxDestination destination = OutboxDestination.MAIN;

    private Integer retryAttempt;

    public OutboxDestination getDestination() {
        return destination;
    }

    public Integer getRetryAttempt() {
        return retryAttempt;
    }

    public void rearm(OutboxDestination destination, Integer retryAttempt) {
        // This row is a reusable dispatch record, not a publication history.
        this.destination = destination;
        this.retryAttempt = retryAttempt;
        published = false;
        publishedAt = null;
    }

    protected OutboxEvent() {
    }

    public OutboxEvent(Long jobId) {
        this.jobId = jobId;
    }

    @PrePersist
    private void onCreate() {
        createdAt = Instant.now();
    }

    public void markPublished() {
        published = true;
        publishedAt = Instant.now();
    }

    public Long getId() { return id; }
    public Long getJobId() { return jobId; }
    public boolean isPublished() { return published; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getPublishedAt() { return publishedAt; }
}
