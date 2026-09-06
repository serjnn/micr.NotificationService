package com.serjnn.NotificationService.kafka;

import com.serjnn.NotificationService.dtos.DiscountNotification;
import com.serjnn.NotificationService.services.NotificationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@RequiredArgsConstructor
@Service
public class KafkaConsumerService {

    private final NotificationService notificationService;

    @KafkaListener(topics = "${spring.kafka.topic.discount}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeDiscountNotification(@Valid @Payload DiscountNotification discount) {
        log.info("Received valid discount notification for client: {}", discount.clientId());
        notificationService.translateDiscountNotification(discount);
    }
}
