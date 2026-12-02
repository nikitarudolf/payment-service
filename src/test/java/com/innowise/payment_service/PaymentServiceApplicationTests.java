package com.innowise.payment_service;

import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.MongoTemplate;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class PaymentServiceApplicationTests {

    @Autowired
    private MongoTemplate mongoTemplate;

    @Test
    void createsPaymentsCollectionAndIndexesOnStartup() {
        assertThat(mongoTemplate.collectionExists("payments")).isTrue();
        assertThat(mongoTemplate.getCollection("payments").listIndexes())
                .extracting(index -> index.get("key", Document.class))
                .contains(
                        new Document("_id", 1),
                        new Document("order_id", 1),
                        new Document("user_id", 1).append("status", 1).append("timestamp", 1),
                        new Document("status", 1).append("timestamp", 1),
                        new Document("user_id", 1).append("idempotency_key", 1));
        assertThat(mongoTemplate.getCollection("payments").listIndexes())
                .filteredOn(index -> Boolean.TRUE.equals(index.getBoolean("unique")))
                .extracting(index -> index.getString("name"))
                .contains("unique_direct_success_payment_per_order", "unique_payment_user_idempotency_key");
    }
}
