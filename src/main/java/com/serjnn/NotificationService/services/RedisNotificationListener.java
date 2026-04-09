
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
        try {
            log.info("Received notification from Redis channel: {}", new String(message.getChannel()));
            DiscountNotification notification = objectMapper.readValue(message.getBody(), DiscountNotification.class);
            notificationService.translateDiscountNotification(notification);
        } catch (IOException e) {
            log.error("Failed to parse Redis notification", e);
        }
    }
}
