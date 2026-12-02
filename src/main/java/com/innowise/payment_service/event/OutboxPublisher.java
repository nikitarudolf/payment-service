package com.innowise.payment_service.event;

import com.innowise.payment_service.entity.OutboxEvent;
import com.innowise.payment_service.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(
        name = "app.outbox.enabled", havingValue = "true", matchIfMissing = true)
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final int BATCH_SIZE = 50;
    private static final long SEND_TIMEOUT_SECONDS = 35;
    private static final long LEASE_SECONDS = 60;
    private static final long RETRY_DELAY_SECONDS = 2;

    private final OutboxEventRepository repository;
    private final PaymentEventProducer producer;

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:2000}")
    public void publishPendingEvents() {
        for (int i = 0; i < BATCH_SIZE; i++) {
            Instant now = Instant.now();
            OutboxEvent event = repository.claimNext(now, now.plusSeconds(LEASE_SECONDS));
            if (event == null || !publish(event)) {
                return;
            }
        }
    }

    private boolean publish(OutboxEvent event) {
        try {
            producer.publish(event.getPaymentCreated()).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            log.warn("Could not publish outbox event {} to Kafka", event.getId(), ex);
            repository.scheduleRetry(event, Instant.now().plusSeconds(RETRY_DELAY_SECONDS), ex.getClass().getSimpleName());
            return false;
        }

        if (!repository.markSent(event, Instant.now())) {
            log.warn("Kafka acknowledged outbox event {} after its claim was replaced", event.getId());
        }
        return true;
    }
}
