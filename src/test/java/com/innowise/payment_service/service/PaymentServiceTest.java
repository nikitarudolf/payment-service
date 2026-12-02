package com.innowise.payment_service.service;

import com.innowise.payment_service.client.OrderClient;
import com.innowise.payment_service.client.RandomNumberClient;
import com.innowise.payment_service.dto.CreatePaymentRequest;
import com.innowise.payment_service.dto.PaymentResponse;
import com.innowise.payment_service.entity.OutboxEvent;
import com.innowise.payment_service.repository.OutboxEventRepository;
import com.innowise.payment_service.entity.Payment;
import com.innowise.payment_service.entity.PaymentStatus;
import com.innowise.payment_service.exception.PaymentAccessDeniedException;
import com.innowise.payment_service.exception.PaymentConflictException;
import com.innowise.payment_service.exception.PaymentValidationException;
import com.innowise.payment_service.mapper.PaymentMapper;
import com.innowise.payment_service.repository.PaymentRepository;
import com.innowise.payment_service.repository.PaymentRepository.PaymentTotal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mapstruct.factory.Mappers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static com.innowise.payment_service.entity.PaymentStatus.FAILED;
import static com.innowise.payment_service.entity.PaymentStatus.SUCCESS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    private static final Long USER_ID = 7L;
    private static final Long OTHER_USER_ID = 8L;
    private static final Long ORDER_ID = 42L;
    private static final String PAYMENT_ID = "payment-id";
    private static final BigDecimal AMOUNT = new BigDecimal("12.50");
    private static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-01-02T00:00:00Z");

    @Mock
    private PaymentRepository paymentRepository;

    private static final String AUTHORIZATION = "Bearer access-token";
    private static final String KEY = "checkout-42";
    private static final CreatePaymentRequest REQUEST = new CreatePaymentRequest(ORDER_ID);

    @Mock
    private OrderClient orderClient;
    @Mock
    private RandomNumberClient random;
    @Mock
    private OutboxEventRepository outbox;
    @Mock
    private PlatformTransactionManager transactions;

    private PaymentService service;

    @BeforeEach
    void setUp() {
        service = new PaymentService(paymentRepository, Mappers.getMapper(PaymentMapper.class), orderClient, random,
                outbox, new TransactionTemplate(transactions));
    }

    @ParameterizedTest
    @CsvSource({"2,SUCCESS", "3,FAILED"})
    void createsPaymentAndOutboxAfterExternalCalls(int number, PaymentStatus expected) {
        givenPayableOrder();
        when(random.getRandomNumber()).thenReturn(number);
        when(transactions.getTransaction(any())).thenReturn(new SimpleTransactionStatus());

        PaymentResponse response = service.create(REQUEST, USER_ID, KEY, AUTHORIZATION);

        var event = ArgumentCaptor.forClass(OutboxEvent.class);
        var payment = ArgumentCaptor.forClass(Payment.class);
        var calls = inOrder(orderClient, random, transactions, paymentRepository, outbox);
        calls.verify(orderClient).getOrder(ORDER_ID, AUTHORIZATION);
        calls.verify(random).getRandomNumber();
        calls.verify(transactions).getTransaction(any());
        calls.verify(paymentRepository).insert(payment.capture());
        calls.verify(outbox).insert(event.capture());
        calls.verify(transactions).commit(any());
        assertThat(response.status()).isEqualTo(expected);
        assertThat(response.userId()).isEqualTo(USER_ID);
        assertThat(response.paymentAmount()).isEqualByComparingTo(AMOUNT);
        assertThat(payment.getValue().getIdempotencyKey()).isEqualTo(KEY);
        assertThat(event.getValue().getPaymentCreated().paymentId()).isEqualTo(response.id());
        assertThat(event.getValue().getPaymentCreated().orderRevision()).isEqualTo(4L);
    }

    @Test
    void replaysSavedPaymentAndRejectsChangedContentWithoutExternalCalls() {
        when(paymentRepository.findByUserIdAndIdempotencyKey(USER_ID, KEY))
                .thenReturn(Optional.of(savedPayment(USER_ID, FAILED)));
        assertThat(service.create(REQUEST, USER_ID, KEY, AUTHORIZATION).id()).isEqualTo(PAYMENT_ID);
        var changedRequest = new CreatePaymentRequest(ORDER_ID + 1);
        assertThatThrownBy(() -> service.create(changedRequest, USER_ID, KEY, AUTHORIZATION))
                .isInstanceOf(PaymentConflictException.class).hasMessageContaining("different order");
        verifyNoInteractions(orderClient, random, transactions, outbox);
    }

    @Test
    void returnsConcurrentWinnerAfterUniqueConstraintRejectsInsert() {
        givenPayableOrder();
        when(random.getRandomNumber()).thenReturn(2);
        when(transactions.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        when(paymentRepository.findByUserIdAndIdempotencyKey(USER_ID, KEY))
                .thenReturn(Optional.empty(), Optional.of(savedPayment(USER_ID, FAILED)));
        when(paymentRepository.insert(any(Payment.class))).thenThrow(new DuplicateKeyException("key"));

        assertThat(service.create(REQUEST, USER_ID, KEY, AUTHORIZATION).status()).isEqualTo(FAILED);
        verify(transactions).rollback(any());
        verifyNoInteractions(outbox);
    }

    @Test
    void doesNotCallRandomApiForAnAlreadyPaidOrder() {
        givenPayableOrder();
        when(paymentRepository.existsByOrderIdAndStatus(ORDER_ID, SUCCESS)).thenReturn(true);

        assertThatThrownBy(() -> service.create(REQUEST, USER_ID, KEY, AUTHORIZATION))
                .isInstanceOf(PaymentConflictException.class).hasMessageContaining("successful payment");
        verifyNoInteractions(random, transactions, outbox);
    }

    private void givenPayableOrder() {
        when(orderClient.getOrder(ORDER_ID, AUTHORIZATION))
                .thenReturn(new OrderClient.OrderSnapshot(ORDER_ID, USER_ID, "NEW", AMOUNT, 4L));
    }

    @ParameterizedTest
    @CsvSource({"false, 7", "true, 8"})
    void searchesByAllowedUserId(boolean admin, Long userId) {
        when(paymentRepository.findByUserId(userId)).thenReturn(List.of(savedPayment(userId, SUCCESS)));

        assertThat(service.findPayments(USER_ID, admin, userId, null, null))
                .singleElement().extracting(PaymentResponse::userId).isEqualTo(userId);
    }

    @Test
    void deniesSearchByAnotherUsersId() {
        assertThatThrownBy(() -> service.findPayments(USER_ID, false, OTHER_USER_ID, null, null))
                .isInstanceOf(PaymentAccessDeniedException.class);
        verifyNoInteractions(paymentRepository);
    }

    @Test
    void searchesOrderPaymentsForCurrentUser() {
        when(paymentRepository.findByOrderIdAndUserId(ORDER_ID, USER_ID))
                .thenReturn(List.of(savedPayment(USER_ID, SUCCESS)));

        assertThat(service.findPayments(USER_ID, false, null, ORDER_ID, null))
                .singleElement().extracting(PaymentResponse::userId).isEqualTo(USER_ID);
    }

    @Test
    void letsAdminSearchOrderPaymentsAcrossUsers() {
        when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(List.of(savedPayment(OTHER_USER_ID, SUCCESS)));

        assertThat(service.findPayments(USER_ID, true, null, ORDER_ID, null))
                .singleElement().extracting(PaymentResponse::userId).isEqualTo(OTHER_USER_ID);
    }

    @Test
    void searchesPaymentsByStatusForCurrentUser() {
        when(paymentRepository.findByStatusAndUserId(FAILED, USER_ID))
                .thenReturn(List.of(savedPayment(USER_ID, FAILED)));

        assertThat(service.findPayments(USER_ID, false, null, null, FAILED))
                .singleElement().extracting(PaymentResponse::status).isEqualTo(FAILED);
    }

    @Test
    void letsAdminSearchPaymentStatusAcrossUsers() {
        when(paymentRepository.findByStatus(FAILED)).thenReturn(List.of(savedPayment(OTHER_USER_ID, FAILED)));

        assertThat(service.findPayments(USER_ID, true, null, null, FAILED))
                .singleElement().extracting(PaymentResponse::userId).isEqualTo(OTHER_USER_ID);
    }

    @Test
    void requiresExactlyOneSearchFilter() {
        assertThatExceptionOfType(PaymentValidationException.class)
                .isThrownBy(() -> service.findPayments(USER_ID, false, null, null, null));
        assertThatExceptionOfType(PaymentValidationException.class)
                .isThrownBy(() -> service.findPayments(USER_ID, false, USER_ID, ORDER_ID, null));
        verifyNoInteractions(paymentRepository);
    }

    @Test
    void returnsTotalForCurrentUser() {
        when(paymentRepository.sumSuccessfulPaymentsByUserId(USER_ID, FROM, TO))
                .thenReturn(Optional.of(new PaymentTotal(AMOUNT)));

        assertThat(service.getTotalForCurrentUser(USER_ID, FROM, TO)).isEqualByComparingTo(AMOUNT);
        verify(paymentRepository).sumSuccessfulPaymentsByUserId(USER_ID, FROM, TO);
    }

    @Test
    void returnsTotalForAllUsers() {
        when(paymentRepository.sumSuccessfulPayments(FROM, TO))
                .thenReturn(Optional.of(new PaymentTotal(AMOUNT)));

        assertThat(service.getTotalForAllUsers(FROM, TO)).isEqualByComparingTo(AMOUNT);
        verify(paymentRepository).sumSuccessfulPayments(FROM, TO);
    }

    @Test
    void returnsZeroWhenNoPaymentsMatchEitherTotal() {
        when(paymentRepository.sumSuccessfulPaymentsByUserId(USER_ID, FROM, TO)).thenReturn(Optional.empty());
        when(paymentRepository.sumSuccessfulPayments(FROM, TO)).thenReturn(Optional.empty());

        assertThat(service.getTotalForCurrentUser(USER_ID, FROM, TO)).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(service.getTotalForAllUsers(FROM, TO)).isEqualByComparingTo(BigDecimal.ZERO);
    }

    @Test
    void rejectsMissingOrInvalidDateRange() {
        assertThatExceptionOfType(PaymentValidationException.class).isThrownBy(() -> service.getTotalForCurrentUser(USER_ID, FROM, FROM));
        assertThatExceptionOfType(PaymentValidationException.class).isThrownBy(() -> service.getTotalForCurrentUser(USER_ID, null, TO));
        assertThatExceptionOfType(PaymentValidationException.class).isThrownBy(() -> service.getTotalForAllUsers(TO, FROM));
        assertThatExceptionOfType(PaymentValidationException.class).isThrownBy(() -> service.getTotalForAllUsers(FROM, null));

        verifyNoInteractions(paymentRepository);
    }

    private Payment savedPayment(Long userId, PaymentStatus status) {
        Payment payment = new Payment();
        payment.setOrderId(ORDER_ID);
        payment.setUserId(userId);
        payment.setStatus(status);
        payment.setTimestamp(FROM);
        payment.setPaymentAmount(AMOUNT);
        payment.setId(PAYMENT_ID);
        return payment;
    }
}
