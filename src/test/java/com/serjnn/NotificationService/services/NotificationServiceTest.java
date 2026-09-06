package com.serjnn.NotificationService.services;

import com.serjnn.NotificationService.config.WebSocketProperties;
import com.serjnn.NotificationService.dtos.DiscountNotification;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.messaging.simp.SimpMessagingTemplate;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class NotificationServiceTest {

    @Mock
    private SimpMessagingTemplate simpMessagingTemplate;

    @Mock
    private NotificationDeduplicator notificationDeduplicator;

    @Spy
    private WebSocketProperties webSocketProperties = new WebSocketProperties();

    @InjectMocks
    private NotificationService notificationService;

    @BeforeEach
    void setUp() {
        webSocketProperties.setClientTopicPrefix("/topic/client/");
    }

    @Test
    @DisplayName("Should send message to WebSocket destination when notification is not duplicate")
    void shouldSendWebSocketMessageWhenNotDuplicate() {
        DiscountNotification notification = new DiscountNotification(100L, 50L, 20.0);
        when(notificationDeduplicator.isDuplicate(notification)).thenReturn(false);

        notificationService.translateDiscountNotification(notification);

        verify(simpMessagingTemplate, times(1))
                .convertAndSend(eq("/topic/client/50"), eq(notification));
    }

    @Test
    @DisplayName("Should skip WebSocket broadcast when notification is duplicate")
    void shouldSkipWebSocketMessageWhenDuplicate() {
        DiscountNotification notification = new DiscountNotification(100L, 50L, 20.0);
        when(notificationDeduplicator.isDuplicate(notification)).thenReturn(true);

        notificationService.translateDiscountNotification(notification);

        verifyNoInteractions(simpMessagingTemplate);
    }

    @Test
    @DisplayName("Should safely ignore null notification")
    void shouldIgnoreNullNotification() {
        notificationService.translateDiscountNotification(null);

        verifyNoInteractions(notificationDeduplicator);
        verifyNoInteractions(simpMessagingTemplate);
    }
}
