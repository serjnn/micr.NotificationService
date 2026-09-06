package com.serjnn.NotificationService;

import com.redis.testcontainers.RedisContainer;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import com.serjnn.NotificationService.services.NotificationDeduplicator;
import com.serjnn.NotificationService.services.NotificationService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@SpringBootTest
@Testcontainers
class NotificationServiceIntegrationTest {

    @Container
    static RedisContainer redis = new RedisContainer(DockerImageName.parse("redis:7-alpine"));

    @Container
    static KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getFirstMappedPort());
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("eureka.client.enabled", () -> "false");
    }

    @SpyBean
    private SimpMessagingTemplate simpMessagingTemplate;

    @SpyBean
    private NotificationService notificationService;

    @SpyBean(name = "dltKafkaTemplate")
    private KafkaTemplate<Object, Object> dltKafkaTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private KafkaTemplate<Object, Object> kafkaTemplate;

    @BeforeEach
    void setUp() {
        if (redisTemplate.getConnectionFactory() != null) {
            redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
        }
    }

    @Test
    @DisplayName("Should consume Kafka notification and broadcast via WebSocket")
    void shouldConsumeKafkaNotificationAndBroadcastViaWebSocket() {
        DiscountNotification notification = new DiscountNotification(100L, 50L, 25.0);

        kafkaTemplate.send("discountNotifTopic", String.valueOf(notification.productId()), notification);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            verify(simpMessagingTemplate, times(1))
                    .convertAndSend(eq("/topic/client/50"), eq(notification));

            String dedupVal = redisTemplate.opsForValue().get("notif:dedup:100:50:25.00");
            assertEquals("SENT", dedupVal);
        });
    }

    @Test
    @DisplayName("Should deduplicate repeated Kafka notifications using Redis")
    void shouldDeduplicateRepeatedKafkaNotifications() {
        DiscountNotification notification = new DiscountNotification(200L, 60L, 30.0);

        // Send same notification twice
        kafkaTemplate.send("discountNotifTopic", String.valueOf(notification.productId()), notification);
        kafkaTemplate.send("discountNotifTopic", String.valueOf(notification.productId()), notification);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            // Verify WebSocket received the message strictly once
            verify(simpMessagingTemplate, times(1))
                    .convertAndSend(eq("/topic/client/60"), eq(notification));
        });
    }

    @Test
    @DisplayName("Should route non-retryable fatal error to DLT topic")
    void shouldRouteFatalErrorToDltTopic() {
        DiscountNotification notification = new DiscountNotification(999L, 888L, 50.0);

        doThrow(new IllegalArgumentException("Fatal processing error"))
                .when(notificationService).translateDiscountNotification(eq(notification));

        kafkaTemplate.send("discountNotifTopic", String.valueOf(notification.productId()), notification);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            verify(notificationService, times(1)).translateDiscountNotification(eq(notification));
            verify(dltKafkaTemplate, atLeastOnce()).send(ArgumentMatchers.any(ProducerRecord.class));
        });
    }

    @Test
    @DisplayName("Should reject message with null fields via @Valid and route to DLT immediately")
    void shouldRejectNullFieldMessageAndRouteToDltImmediately() {
        DiscountNotification invalidNotification = new DiscountNotification(null, 50L, 20.0);

        kafkaTemplate.send("discountNotifTopic", "null-product", invalidNotification);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            verify(notificationService, never()).translateDiscountNotification(eq(invalidNotification));
            verify(dltKafkaTemplate, atLeastOnce()).send(ArgumentMatchers.any(ProducerRecord.class));
        });
    }
}
