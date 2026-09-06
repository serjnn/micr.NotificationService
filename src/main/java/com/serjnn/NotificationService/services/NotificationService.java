package com.serjnn.NotificationService.services;

import com.serjnn.NotificationService.config.WebSocketProperties;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final SimpMessagingTemplate simpMessagingTemplate;
    private final NotificationDeduplicator notificationDeduplicator;
    private final WebSocketProperties webSocketProperties;

    public void translateDiscountNotification(DiscountNotification discountNotification) {
        if (discountNotification == null) {
            log.warn("Received null discount notification, skipping.");
            return;
        }

        if (notificationDeduplicator.isDuplicate(discountNotification)) {
            log.info("Skipping duplicate notification for product: {}, client: {}",
                    discountNotification.productId(), discountNotification.clientId());
            return;
        }

        String destination = webSocketProperties.getClientTopicPrefix() + discountNotification.clientId();
        log.info("Sending discount notification to destination: {}, client: {}",
                destination, discountNotification.clientId());
        simpMessagingTemplate.convertAndSend(destination, discountNotification);
    }
}
