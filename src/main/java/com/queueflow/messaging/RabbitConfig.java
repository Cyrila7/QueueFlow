package com.queueflow.messaging;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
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

    // Keep main queue arguments unchanged. Apply DLX routing with a broker policy (see docs/dlq-migration.md).
    @Bean
    public DirectExchange jobsDeadLetterExchange(
            @Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return new DirectExchange(name + ".dlx", true, false);
    }

    @Bean
    public Queue jobsDeadLetterQueue(@Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return new Queue(name + ".dlq", true);
    }

    @Bean
    public Binding jobsDeadLetterBinding(@Qualifier("jobsDeadLetterQueue") Queue queue,
            DirectExchange jobsDeadLetterExchange,
            @Value("${queueflow.jobs.queue:queueflow.jobs}") String name) {
        return BindingBuilder.bind(queue).to(jobsDeadLetterExchange).with(name);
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
