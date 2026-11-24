package com.queueflow.messaging;

import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class JobProducerTests {
    @Test
    void brokerNackIsNotTreatedAsSuccessfulPublication() {
        RabbitTemplate rabbit = mock(RabbitTemplate.class);
        doAnswer(invocation -> {
            CorrelationData correlation = invocation.getArgument(4);
            correlation.getFuture().complete(new CorrelationData.Confirm(false, "rejected"));
            return null;
        }).when(rabbit).convertAndSend(anyString(), anyString(), any(Object.class),
                any(MessagePostProcessor.class), any(CorrelationData.class));
        JobProducer producer = new JobProducer(rabbit, new Queue("test"));
        assertThatThrownBy(() -> producer.publishRetry(42L, 1)).isInstanceOf(AmqpException.class);
    }

    @Test
    void confirmationFailureIsNotTreatedAsSuccessfulPublication() {
        RabbitTemplate rabbit = mock(RabbitTemplate.class);
        doAnswer(invocation -> {
            CorrelationData correlation = invocation.getArgument(4);
            correlation.getFuture().completeExceptionally(new TimeoutException("connection lost"));
            return null;
        }).when(rabbit).convertAndSend(anyString(), anyString(), any(Object.class),
                any(MessagePostProcessor.class), any(CorrelationData.class));
        assertThatThrownBy(() -> new JobProducer(rabbit, new Queue("test")).publishRetry(42L, 2))
                .isInstanceOf(AmqpException.class);
    }
}
