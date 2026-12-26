package com.queueflow.messaging;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "queueflow.outbox.scheduling.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxSchedulingConfig {
    // Tests disable both scheduled polls and invoke publishing/recovery explicitly.
}
