package com.innowise.payment_service.entity;

import com.innowise.payment_service.event.CreatePaymentEvent;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Document("outbox_events")
public class OutboxEvent {

    public enum Status {
        PENDING, SENT
    }

    @Id
    private String id;
    private Status status;
    private Instant createdAt;
    private Instant availableAt;
    private String claimToken;
    private int attemptCount;
    private String lastError;
    private Instant sentAt;
    private CreatePaymentEvent paymentCreated;

    public OutboxEvent(CreatePaymentEvent event) {
        id = event.eventId().toString();
        paymentCreated = event;
        status = Status.PENDING;
        createdAt = event.timestamp();
        availableAt = createdAt;
    }

}
