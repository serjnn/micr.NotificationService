package com.serjnn.NotificationService.dtos;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

public record DiscountNotification(
        @NotNull(message = "productId must not be null")
        Long productId,

        @NotNull(message = "clientId must not be null")
        Long clientId,

        @NotNull(message = "discount must not be null")
        @PositiveOrZero(message = "discount must be positive or zero")
        Double discount
) {}
