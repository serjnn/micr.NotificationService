package com.serjnn.NotificationService.services;


import com.serjnn.NotificationService.dtos.DiscountNotification;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final SimpMessagingTemplate simpMessagingTemplate;

    @Value("${websocket.client-topic-prefix}")
    private String clientTopicPrefix;


    public void translateDiscountNotification(DiscountNotification discountNotification) {
        String destination = clientTopicPrefix + discountNotification.getClientId();
        log.info("Sending discount notification to destination: {}, client: {}", destination, discountNotification.getClientId());
        simpMessagingTemplate.convertAndSend(destination, discountNotification);

    }


}


