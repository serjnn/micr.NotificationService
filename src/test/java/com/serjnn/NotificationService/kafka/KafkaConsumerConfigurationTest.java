package com.serjnn.NotificationService.kafka;

import com.serjnn.NotificationService.config.KafkaConfigProperties;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.backoff.FixedBackOff;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerConfigurationTest {

    private KafkaConsumerConfiguration configuration;
    private KafkaConfigProperties kafkaConfigProperties;

    @Mock
    private KafkaTemplate<Object, Object> dltKafkaTemplate;

    @Mock
    private Consumer<?, ?> consumer;

    @Mock
    private MessageListenerContainer container;

    @BeforeEach
    void setUp() {
        kafkaConfigProperties = new KafkaConfigProperties();
        kafkaConfigProperties.setBootstrapServers("localhost:9092");
        kafkaConfigProperties.getConsumer().setGroupId("notification_group");
        kafkaConfigProperties.getConsumer().setEnableAutoCommit(false);
        kafkaConfigProperties.getConsumer().setAutoCommitInterval(100);
        kafkaConfigProperties.getConsumer().setAutoOffsetReset("earliest");
        kafkaConfigProperties.setTrustedPackages("*");

        configuration = new KafkaConsumerConfiguration(kafkaConfigProperties, new SimpleMeterRegistry(), mock(org.springframework.validation.Validator.class));
    }

    @Test
    @DisplayName("Should configure Kafka error handler with non-retryable IllegalArgumentException")
    void shouldConfigureErrorHandler() {
        CommonErrorHandler handler = configuration.kafkaErrorHandler(dltKafkaTemplate);

        assertNotNull(handler);
        assertInstanceOf(DefaultErrorHandler.class, handler);

        DefaultErrorHandler defaultErrorHandler = (DefaultErrorHandler) handler;
        assertTrue(defaultErrorHandler.isAckAfterHandle());
    }

    @Test
    @DisplayName("Should immediately publish to DLT on non-retryable IllegalArgumentException")
    void shouldImmediatelyPublishToDltOnNonRetryableException() {
        CommonErrorHandler handler = configuration.kafkaErrorHandler(dltKafkaTemplate);
        DefaultErrorHandler defaultErrorHandler = (DefaultErrorHandler) handler;
        ConsumerRecord<String, DiscountNotification> record =
                new ConsumerRecord<>("discountNotifTopic", 0, 10L, "1", new DiscountNotification(1L, 20L, 10.0));
        IllegalArgumentException exception = new IllegalArgumentException("Invalid payload");

        CompletableFuture<SendResult<Object, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(dltKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        defaultErrorHandler.handleOne(exception, record, consumer, container);

        verify(dltKafkaTemplate, times(1)).send(any(ProducerRecord.class));
    }

    @Test
    @DisplayName("Should immediately publish to DLT on validation error (MethodArgumentNotValidException)")
    void shouldImmediatelyPublishToDltOnValidationException() {
        CommonErrorHandler handler = configuration.kafkaErrorHandler(dltKafkaTemplate);
        DefaultErrorHandler defaultErrorHandler = (DefaultErrorHandler) handler;
        ConsumerRecord<String, DiscountNotification> record =
                new ConsumerRecord<>("discountNotifTopic", 0, 10L, "1", new DiscountNotification(null, 20L, 10.0));
        org.springframework.messaging.handler.annotation.support.MethodArgumentNotValidException exception =
                mock(org.springframework.messaging.handler.annotation.support.MethodArgumentNotValidException.class);

        CompletableFuture<SendResult<Object, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(dltKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        defaultErrorHandler.handleOne(exception, record, consumer, container);

        verify(dltKafkaTemplate, times(1)).send(any(ProducerRecord.class));
    }

    @Test
    @DisplayName("Should not immediately publish to DLT on transient exception")
    void shouldNotImmediatelyPublishToDltOnTransientException() {
        CommonErrorHandler handler = configuration.kafkaErrorHandler(dltKafkaTemplate);
        DefaultErrorHandler defaultErrorHandler = (DefaultErrorHandler) handler;
        ConsumerRecord<String, DiscountNotification> record =
                new ConsumerRecord<>("discountNotifTopic", 0, 10L, "1", new DiscountNotification(1L, 20L, 10.0));
        RuntimeException transientException = new RuntimeException("Transient issue");

        defaultErrorHandler.handleOne(transientException, record, consumer, container);

        verify(dltKafkaTemplate, never()).send(any(ProducerRecord.class));
    }

    @Test
    @DisplayName("Should publish to DLT when retries are exhausted")
    void shouldPublishToDltWhenRetriesAreExhausted() {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltKafkaTemplate);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 2L));

        ConsumerRecord<String, DiscountNotification> record =
                new ConsumerRecord<>("discountNotifTopic", 0, 10L, "1", new DiscountNotification(1L, 20L, 10.0));
        RuntimeException transientException = new RuntimeException("Transient issue");

        CompletableFuture<SendResult<Object, Object>> future = CompletableFuture.completedFuture(mock(SendResult.class));
        when(dltKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        errorHandler.handleOne(transientException, record, consumer, container);
        errorHandler.handleOne(transientException, record, consumer, container);
        verify(dltKafkaTemplate, never()).send(any(ProducerRecord.class));

        errorHandler.handleOne(transientException, record, consumer, container);
        verify(dltKafkaTemplate, times(1)).send(any(ProducerRecord.class));
    }

    @Test
    @DisplayName("Should configure listener container factory with single record and RECORD ack mode")
    void shouldConfigureListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, DiscountNotification> factory =
                configuration.kafkaListenerContainerFactory(dltKafkaTemplate);

        assertNotNull(factory);
        assertFalse(factory.isBatchListener());
        assertEquals(ContainerProperties.AckMode.RECORD, factory.getContainerProperties().getAckMode());
    }

    @Test
    @DisplayName("Should create consumer factory")
    void shouldCreateConsumerFactory() {
        ConsumerFactory<String, DiscountNotification> consumerFactory = configuration.consumerFactory();
        assertNotNull(consumerFactory);
    }
}
