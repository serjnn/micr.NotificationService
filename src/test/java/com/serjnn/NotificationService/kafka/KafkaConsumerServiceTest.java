package com.serjnn.NotificationService.kafka;

import com.serjnn.NotificationService.dtos.DiscountNotification;
import com.serjnn.NotificationService.services.NotificationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerServiceTest {

    @Mock
    private NotificationService notificationService;

    private KafkaConsumerService kafkaConsumerService;

    @BeforeEach
    void setUp() {
        kafkaConsumerService = new KafkaConsumerService(notificationService);
    }

    @Test
    @DisplayName("Should pass consumed discount notification to NotificationService")
    void shouldConsumeDiscountNotification() {
        DiscountNotification notification = new DiscountNotification(10L, 20L, 30.0);

        kafkaConsumerService.consumeDiscountNotification(notification);

        verify(notificationService, times(1)).translateDiscountNotification(notification);
    }
}
