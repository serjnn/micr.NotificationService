
package com.serjnn.NotificationService.services;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Slf4j
@Service
@RequiredArgsConstructor
public class RedisNotificationListener implements MessageListener {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel());
        String body = new String(message.getBody());
        log.info("Received message from Redis channel: {}. Body: {}", channel, body);
        try {
            DiscountNotification notification = objectMapper.readValue(message.getBody(), DiscountNotification.class);
            log.info("Successfully parsed notification for client: {}, product: {}", notification.getClientId(), notification.getProductId());
            notificationService.translateDiscountNotification(notification);
        } catch (IOException e) {
            log.error("Failed to parse Redis notification. Body was: {}. Error: {}", body, e.getMessage());
        }
    }
}
