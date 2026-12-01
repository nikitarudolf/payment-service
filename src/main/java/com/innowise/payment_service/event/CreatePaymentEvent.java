package com.innowise.payment_service.event;

import org.springframework.data.mongodb.core.mapping.Field;
import org.springframework.data.mongodb.core.mapping.FieldType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record CreatePaymentEvent(
        UUID eventId,
        String eventType,
        String paymentId,
        Long orderId,
        Long userId,
        String status,
        @Field(targetType = FieldType.DECIMAL128) BigDecimal paymentAmount,
        Long orderRevision,
        Instant timestamp,
        int schemaVersion
) {
}
