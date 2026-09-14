package com.serjnn.NotificationService.dtos;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

public record DiscountNotification(
        @NotNull @Positive Long productId,
        @NotNull @Positive Long clientId,
        @NotNull @PositiveOrZero Double discount
) {}
