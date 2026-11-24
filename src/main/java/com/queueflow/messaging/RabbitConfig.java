package com.queueflow.messaging;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {
    @Bean
    public Queue jobsQueue(@Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return new Queue(name, true);
    }

    @Bean
    public Queue firstRetryQueue(@Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return retryQueue(name, 2);
    }

    @Bean
    public Queue secondRetryQueue(@Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return retryQueue(name, 4);
    }

    private Queue retryQueue(String name, int seconds) {
        return QueueBuilder.durable(name + ".retry." + seconds + "s")
                .ttl(seconds * 1000)
                .deadLetterExchange("")
                .deadLetterRoutingKey(name)
                .build();
    }
}
