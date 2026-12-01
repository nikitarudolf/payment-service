package com.innowise.payment_service.service;

import com.innowise.payment_service.client.OrderClient;
import com.innowise.payment_service.client.RandomNumberClient;
import com.innowise.payment_service.dto.CreatePaymentRequest;
import com.innowise.payment_service.dto.PaymentResponse;
import com.innowise.payment_service.entity.OutboxEvent;
import com.innowise.payment_service.entity.Payment;
import com.innowise.payment_service.entity.PaymentStatus;
import com.innowise.payment_service.event.CreatePaymentEvent;
import com.innowise.payment_service.exception.PaymentAccessDeniedException;
import com.innowise.payment_service.exception.PaymentConflictException;
import com.innowise.payment_service.exception.PaymentPersistenceException;
import com.innowise.payment_service.exception.PaymentValidationException;
import com.innowise.payment_service.mapper.PaymentMapper;
import com.innowise.payment_service.repository.OutboxEventRepository;
import com.innowise.payment_service.repository.PaymentRepository;
import com.innowise.payment_service.repository.PaymentRepository.PaymentTotal;
import com.mongodb.MongoException;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

@Service
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final PaymentMapper paymentMapper;
    private final OrderClient orderClient;
    private final RandomNumberClient randomNumberClient;
    private final OutboxEventRepository outbox;
    private final TransactionTemplate transaction;

    public PaymentResponse create(CreatePaymentRequest request, Long userId, String idempotencyKey,
                                  String authorization) {
        Payment existing = paymentRepository.findByUserIdAndIdempotencyKey(userId, idempotencyKey).orElse(null);
        if (existing != null) {
            return replay(existing, request);
        }

        Long orderId = request.orderId();
        OrderClient.OrderSnapshot order = orderClient.getOrder(orderId, authorization);
        if (!userId.equals(order.userId())) {
            throw new PaymentAccessDeniedException("Order access denied");
        }
        if (!"NEW".equals(order.status()) || order.totalPrice().signum() <= 0) {
            throw new PaymentConflictException("Order is not payable");
        }
        if (paymentRepository.existsByOrderIdAndStatus(orderId, PaymentStatus.SUCCESS)) {
            throw new PaymentConflictException("Order already has a successful payment");
        }
        if (paymentRepository.hasUnfinishedLegacyPayment(orderId)) {
            throw new PaymentConflictException("Order has an unresolved legacy payment");
        }

        Payment payment = paymentMapper.toEntity(request);
        payment.setId(UUID.randomUUID().toString());
        payment.setUserId(userId);
        payment.setIdempotencyKey(idempotencyKey);
        payment.setPaymentAmount(order.totalPrice());
        payment.setStatus(randomNumberClient.getRandomNumber() % 2 == 0 ? PaymentStatus.SUCCESS : PaymentStatus.FAILED);
        payment.setTimestamp(Instant.ofEpochMilli(System.currentTimeMillis()));
        CreatePaymentEvent event = new CreatePaymentEvent(UUID.randomUUID(), "CREATE_PAYMENT",
                payment.getId(), orderId, userId, payment.getStatus().name(), payment.getPaymentAmount(),
                order.paymentRevision(), payment.getTimestamp(), 1);
        return persist(payment, event, request);
    }

    private PaymentResponse persist(Payment payment, CreatePaymentEvent event, CreatePaymentRequest request) {
        for (int attempt = 1; ; attempt++) {
            try {
                transaction.executeWithoutResult(status -> {
                    paymentRepository.insert(payment);
                    outbox.insert(new OutboxEvent(event));
                });
                return paymentMapper.toResponse(payment);
            } catch (DuplicateKeyException ex) {
                return handleDuplicatePayment(payment, request, ex);
            } catch (RuntimeException ex) {
                MongoException mongo = findMongoException(ex).orElseThrow(() -> ex);
                if (mongo.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) {
                    return paymentRepository.findByUserIdAndIdempotencyKey(payment.getUserId(), payment.getIdempotencyKey())
                            .map(existing -> replay(existing, request))
                            .orElseThrow(() -> new PaymentPersistenceException(
                                    "Payment outcome is uncertain. Retry with the same Idempotency-Key", ex));
                }
                if (!mongo.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
                    throw ex;
                }
                if (attempt == 3) {
                    throw new PaymentPersistenceException(
                            "Could not save payment. Retry with the same Idempotency-Key", ex);
                }
            }
        }
    }

    private PaymentResponse handleDuplicatePayment(Payment payment, CreatePaymentRequest request,
                                                   DuplicateKeyException exception) {
        Payment existing = paymentRepository.findByUserIdAndIdempotencyKey(
                payment.getUserId(), payment.getIdempotencyKey()).orElse(null);
        if (existing != null) {
            return replay(existing, request);
        }
        if (paymentRepository.existsByOrderIdAndStatus(payment.getOrderId(), PaymentStatus.SUCCESS)) {
            throw new PaymentConflictException("Order already has a successful payment", exception);
        }
        throw exception;
    }

    private Optional<MongoException> findMongoException(RuntimeException exception) {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof MongoException mongo) {
                return Optional.of(mongo);
            }
        }
        return Optional.empty();
    }

    private PaymentResponse replay(Payment existing, CreatePaymentRequest request) {
        if (!existing.getOrderId().equals(request.orderId())) {
            throw new PaymentConflictException("Idempotency-Key was already used for a different order");
        }
        return paymentMapper.toResponse(existing);
    }

    public List<PaymentResponse> findPayments(Long currentUserId, boolean admin, Long userId, Long orderId,
                                              PaymentStatus status) {
        long filterCount = Stream.of(userId, orderId, status).filter(Objects::nonNull).count();
        if (filterCount != 1) {
            throw new PaymentValidationException("Specify exactly one payment filter");
        }

        if (userId != null) {
            if (!admin && !userId.equals(currentUserId)) {
                throw new PaymentAccessDeniedException("Access denied");
            }
            return paymentMapper.toResponseList(paymentRepository.findByUserId(userId));
        }
        if (orderId != null) {
            List<Payment> payments = admin
                    ? paymentRepository.findByOrderId(orderId)
                    : paymentRepository.findByOrderIdAndUserId(orderId, currentUserId);
            return paymentMapper.toResponseList(payments);
        }

        List<Payment> payments = admin
                ? paymentRepository.findByStatus(status)
                : paymentRepository.findByStatusAndUserId(status, currentUserId);
        return paymentMapper.toResponseList(payments);
    }

    @PreAuthorize("isAuthenticated() and #userId == authentication.principal")
    public BigDecimal getTotalForCurrentUser(Long userId, Instant from, Instant to) {
        validateDateRange(from, to);
        return paymentRepository.sumSuccessfulPaymentsByUserId(userId, from, to)
                .map(PaymentTotal::amount)
                .orElse(BigDecimal.ZERO);
    }

    @PreAuthorize("hasRole('ADMIN')")
    public BigDecimal getTotalForAllUsers(Instant from, Instant to) {
        validateDateRange(from, to);
        return paymentRepository.sumSuccessfulPayments(from, to)
                .map(PaymentTotal::amount)
                .orElse(BigDecimal.ZERO);
    }

    private void validateDateRange(Instant from, Instant to) {
        if (from == null || to == null || !from.isBefore(to)) {
            throw new PaymentValidationException("Invalid payment date range");
        }
    }
}
