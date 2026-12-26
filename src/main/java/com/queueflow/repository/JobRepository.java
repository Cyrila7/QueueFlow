package com.queueflow.repository;

import java.util.Optional;

import com.queueflow.entity.Job;
import org.springframework.data.jpa.repository.JpaRepository;

public interface JobRepository extends JpaRepository<Job, Long> {
    @org.springframework.data.jpa.repository.Lock(jakarta.persistence.LockModeType.PESSIMISTIC_WRITE)
    @org.springframework.data.jpa.repository.Query("select j from Job j where j.id = :id")
    Optional<Job> findByIdForUpdate(@org.springframework.data.repository.query.Param("id") Long id);

    @org.springframework.data.jpa.repository.Query("""
            select j.id from Job j where j.status = com.queueflow.entity.JobStatus.PROCESSING
            and coalesce(j.processingStartedAt, j.updatedAt) <= :cutoff
            order by j.id
            """)
    java.util.List<Long> findExpiredProcessingIds(
            @org.springframework.data.repository.query.Param("cutoff") java.time.Instant cutoff,
            org.springframework.data.domain.Pageable pageable);

    Optional<Job> findByIdempotencyKey(String idempotencyKey);
}
