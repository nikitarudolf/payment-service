package com.innowise.payment_service.repository;

import com.innowise.payment_service.entity.OutboxEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.UUID;

import static com.innowise.payment_service.entity.OutboxEvent.Status.PENDING;
import static com.innowise.payment_service.entity.OutboxEvent.Status.SENT;

@Repository
@RequiredArgsConstructor
public class OutboxEventRepository {

    private static final String STATUS = "status";
    private static final String AVAILABLE_AT = "availableAt";
    private static final String CLAIM_TOKEN = "claimToken";

    private final MongoTemplate mongoTemplate;

    public void insert(OutboxEvent event) {
        mongoTemplate.insert(event);
    }

    public OutboxEvent claimNext(Instant now, Instant leaseExpiresAt) {
        Query query = Query.query(Criteria.where(STATUS).is(PENDING).and(AVAILABLE_AT).lte(now)
                .and("paymentCreated").exists(true))
                .with(Sort.by(AVAILABLE_AT, "_id"));
        return mongoTemplate.findAndModify(query, Update.update(AVAILABLE_AT, leaseExpiresAt)
                        .set(CLAIM_TOKEN, UUID.randomUUID().toString()).inc("attemptCount", 1),
                FindAndModifyOptions.options().returnNew(true), OutboxEvent.class);
    }

    public boolean markSent(OutboxEvent event, Instant sentAt) {
        Update update = Update.update(STATUS, SENT).set("sentAt", sentAt)
                .unset(AVAILABLE_AT).unset(CLAIM_TOKEN).unset("lastError");
        return mongoTemplate.updateFirst(currentClaim(event), update, OutboxEvent.class).getModifiedCount() == 1;
    }

    public void scheduleRetry(OutboxEvent event, Instant retryAt, String error) {
        mongoTemplate.updateFirst(currentClaim(event), Update.update(AVAILABLE_AT, retryAt)
                .set("lastError", error).unset(CLAIM_TOKEN), OutboxEvent.class);
    }

    private Query currentClaim(OutboxEvent event) {
        return Query.query(Criteria.where("_id").is(event.getId())
                .and(STATUS).is(PENDING).and(CLAIM_TOKEN).is(event.getClaimToken()));
    }
}
