package com.serjnn.NotificationService.kafka;


import com.serjnn.NotificationService.dtos.DiscountNotification;
import com.serjnn.NotificationService.services.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@RequiredArgsConstructor
@Service
public class KafkaConsumerService {


    private final NotificationService notificationService;

    @KafkaListener(topics = "${spring.kafka.topic.discount}", groupId = "${spring.kafka.consumer.group-id}")
    public void  consumeDiscountNotification(DiscountNotification discount) {
        log.info("Received discount notification for client: {}", discount.getClientId());
        notificationService.translateDiscountNotification(discount);


    }
}
