package com.queueflow.repository;

import java.util.List;
import java.util.Optional;
import com.queueflow.entity.OutboxEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findByPublishedFalseOrderByIdAsc(Pageable pageable);
    Optional<OutboxEvent> findByJobId(Long jobId);
}
