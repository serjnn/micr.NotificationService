package com.serjnn.NotificationService.services;

import com.serjnn.NotificationService.config.AppNotificationProperties;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationDeduplicator {

    private final StringRedisTemplate redisTemplate;
    private final AppNotificationProperties notificationProperties;

    /**
     * Checks if this notification has already been processed within the dedup TTL window.
     * Uses atomic Redis SETNX with expiration.
     *
     * @param notification the discount notification to check
     * @return true if the notification is a duplicate (already sent), false if it's new
     */
    public boolean isDuplicate(DiscountNotification notification) {
        if (notification == null || notification.productId() == null || notification.clientId() == null) {
            return false;
        }

        String key = String.format("notif:dedup:%d:%d:%.2f",
                notification.productId(),
                notification.clientId(),
                notification.discount() != null ? notification.discount() : 0.0);

        long ttlMinutes = notificationProperties.getDedupTtlMinutes();
        Boolean isFirst = redisTemplate.opsForValue()
                .setIfAbsent(key, "SENT", Duration.ofMinutes(ttlMinutes));

        if (Boolean.FALSE.equals(isFirst)) {
            log.warn("Duplicate discount notification detected for key: {}. Dropping message.", key);
            return true;
        }

        log.debug("Notification marked in Redis with key: {}, TTL: {}m", key, ttlMinutes);
        return false;
    }
}
