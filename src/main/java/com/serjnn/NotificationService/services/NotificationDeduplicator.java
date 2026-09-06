package com.serjnn.NotificationService.services;

import com.serjnn.NotificationService.dtos.DiscountNotification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationDeduplicator {

    private final StringRedisTemplate redisTemplate;

    @Value("${app.notification.dedup-ttl-minutes:60}")
    private long dedupTtlMinutes;

    /**
     * Checks if this notification has already been processed within the dedup TTL window.
     * Uses atomic Redis SETNX with expiration.
     *
     * @param notification the discount notification to check
     * @return true if the notification is a duplicate (already sent), false if it's new
     */
    public boolean isDuplicate(DiscountNotification notification) {
        if (notification == null || notification.getProductId() == null || notification.getClientId() == null) {
            return false;
        }

        String key = String.format("notif:dedup:%d:%d:%.2f",
                notification.getProductId(),
                notification.getClientId(),
                notification.getDiscount() != null ? notification.getDiscount() : 0.0);

        Boolean isFirst = redisTemplate.opsForValue()
                .setIfAbsent(key, "SENT", Duration.ofMinutes(dedupTtlMinutes));

        if (Boolean.FALSE.equals(isFirst)) {
            log.warn("Duplicate discount notification detected for key: {}. Dropping message.", key);
            return true;
        }

        log.debug("Notification marked in Redis with key: {}, TTL: {}m", key, dedupTtlMinutes);
        return false;
    }
}
