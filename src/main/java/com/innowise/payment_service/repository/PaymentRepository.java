package com.innowise.payment_service.repository;

import com.innowise.payment_service.entity.Payment;
import com.innowise.payment_service.entity.PaymentStatus;
import org.springframework.data.mongodb.repository.Aggregation;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.data.mongodb.repository.Query;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface PaymentRepository extends MongoRepository<Payment, String> {

    Optional<Payment> findByUserIdAndIdempotencyKey(Long userId, String idempotencyKey);

    boolean existsByOrderIdAndStatus(Long orderId, PaymentStatus status);

    @Query(value = "{ 'order_id': ?0, 'status': { '$nin': ['SUCCESS', 'FAILED', 'REJECTED'] } }", exists = true)
    boolean hasUnfinishedLegacyPayment(Long orderId);

    @Query("{ 'user_id': ?0, 'status': { '$in': ['SUCCESS', 'FAILED'] } }")
    List<Payment> findByUserId(Long userId);

    @Query("{ 'order_id': ?0, 'status': { '$in': ['SUCCESS', 'FAILED'] } }")
    List<Payment> findByOrderId(Long orderId);

    List<Payment> findByStatus(PaymentStatus status);

    @Query("{ 'order_id': ?0, 'user_id': ?1, 'status': { '$in': ['SUCCESS', 'FAILED'] } }")
    List<Payment> findByOrderIdAndUserId(Long orderId, Long userId);

    List<Payment> findByStatusAndUserId(PaymentStatus status, Long userId);

    @Aggregation(pipeline = {
            "{ '$match': { 'user_id': ?0, 'status': 'SUCCESS', 'timestamp': { '$gte': ?1, '$lt': ?2 } } }",
            "{ '$group': { '_id': null, 'amount': { '$sum': '$payment_amount' } } }"
    })
    Optional<PaymentTotal> sumSuccessfulPaymentsByUserId(Long userId, Instant from, Instant to);

    @Aggregation(pipeline = {
            "{ '$match': { 'status': 'SUCCESS', 'timestamp': { '$gte': ?0, '$lt': ?1 } } }",
            "{ '$group': { '_id': null, 'amount': { '$sum': '$payment_amount' } } }"
    })
    Optional<PaymentTotal> sumSuccessfulPayments(Instant from, Instant to);

    record PaymentTotal(BigDecimal amount) {
    }
}
