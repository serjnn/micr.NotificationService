package com.serjnn.NotificationService.services;

import com.serjnn.NotificationService.config.AppNotificationProperties;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class NotificationDeduplicatorTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Spy
    private AppNotificationProperties notificationProperties = new AppNotificationProperties();

    @InjectMocks
    private NotificationDeduplicator deduplicator;

    @BeforeEach
    void setUp() {
        notificationProperties.setDedupTtlMinutes(60L);
    }

    @Test
    @DisplayName("Should return false when notification is seen for the first time (not duplicate)")
    void shouldReturnFalseForNewNotification() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq("notif:dedup:100:200:15.00"), eq("SENT"), eq(Duration.ofMinutes(60))))
                .thenReturn(true);

        DiscountNotification notification = new DiscountNotification(100L, 200L, 15.0);
        boolean isDuplicate = deduplicator.isDuplicate(notification);

        assertFalse(isDuplicate);
        verify(valueOperations, times(1)).setIfAbsent(eq("notif:dedup:100:200:15.00"), eq("SENT"), eq(Duration.ofMinutes(60)));
    }

    @Test
    @DisplayName("Should return true when notification key already exists in Redis (is duplicate)")
    void shouldReturnTrueForDuplicateNotification() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq("notif:dedup:100:200:15.00"), eq("SENT"), eq(Duration.ofMinutes(60))))
                .thenReturn(false);

        DiscountNotification notification = new DiscountNotification(100L, 200L, 15.0);
        boolean isDuplicate = deduplicator.isDuplicate(notification);

        assertTrue(isDuplicate);
    }

    @Test
    @DisplayName("Should handle null notification or null fields safely")
    void shouldHandleNullGracefully() {
        assertFalse(deduplicator.isDuplicate(null));
        assertFalse(deduplicator.isDuplicate(new DiscountNotification(null, 200L, 10.0)));
        assertFalse(deduplicator.isDuplicate(new DiscountNotification(100L, null, 10.0)));
        verifyNoInteractions(redisTemplate);
    }
}
