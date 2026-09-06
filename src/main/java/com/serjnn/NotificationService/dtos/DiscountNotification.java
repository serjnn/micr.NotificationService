package com.serjnn.NotificationService.dtos;

public record DiscountNotification(
        Long productId,
        Long clientId,
        Double discount
) {}
