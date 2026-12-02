package com.innowise.payment_service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.innowise.payment_service.dto.PaymentResponse;
import com.innowise.payment_service.entity.OutboxEvent;
import com.innowise.payment_service.event.CreatePaymentEvent;
import com.innowise.payment_service.event.OutboxPublisher;
import com.innowise.payment_service.event.PaymentEventProducer;
import com.innowise.payment_service.repository.OutboxEventRepository;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.innowise.payment_service.dto.PaymentTotalResponse;
import com.innowise.payment_service.entity.Payment;
import com.innowise.payment_service.entity.PaymentStatus;
import com.innowise.payment_service.repository.PaymentRepository;
import com.mongodb.MongoException;
import io.jsonwebtoken.Jwts;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import javax.crypto.SecretKey;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static com.innowise.payment_service.entity.PaymentStatus.FAILED;
import static com.innowise.payment_service.entity.PaymentStatus.SUCCESS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "app.outbox.enabled=false")
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class PaymentIntegrationTest {

    private static final String PAYMENTS_PATH = "/api/v1/payments";
    private static final String TOPIC = "payment-integration-create-payment";
    private static final String ORDER_PATH = "/api/v1/orders/42";
    private static final String RANDOM_NUMBER_PATH = "/integers/";
    private static final Long USER_ID = 7L;
    private static final Long OTHER_USER_ID = 8L;
    private static final Long ORDER_ID = 42L;
    private static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-01-02T00:00:00Z");
    private static final SecretKey JWT_KEY = Jwts.SIG.HS256.key().build();
    private static final WireMockServer RANDOM_NUMBER_API = new WireMockServer(options().dynamicPort());

    static {
        RANDOM_NUMBER_API.start();
    }

    @Autowired
    private MockMvc mvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MongoTemplate mongoTemplate;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private KafkaContainer broker;

    @MockitoSpyBean
    private OutboxEventRepository outbox;

    @MockitoSpyBean
    private PaymentEventProducer producer;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("jwt.secret", () -> Base64.getEncoder().encodeToString(JWT_KEY.getEncoded()));
        registry.add("services.random-number-url", RANDOM_NUMBER_API::baseUrl);
        registry.add("services.order-url", RANDOM_NUMBER_API::baseUrl);
        registry.add("app.kafka.topics.create-payment", () -> TOPIC);
    }

    @BeforeEach
    void resetData() {
        paymentRepository.deleteAll();
        mongoTemplate.getCollection("outbox_events").deleteMany(new Document());
        RANDOM_NUMBER_API.resetAll();
    }

    @AfterAll
    static void stopRandomNumberApi() {
        RANDOM_NUMBER_API.stop();
    }

    @ParameterizedTest
    @CsvSource({"2,SUCCESS", "3,FAILED"})
    void storesThePaymentAndEventUsingOrderData(int number, PaymentStatus expected) throws Exception {
        String token = bearer(USER_ID, "USER");
        stubOrder(USER_ID, "NEW");
        stubRandom(200, Integer.toString(number));
        PaymentResponse payment = expectCreated(UUID.randomUUID(), ORDER_ID, token);
        assertThat(payment.status()).isEqualTo(expected);
        assertThat(payment.paymentAmount()).isEqualByComparingTo("12.50");
        assertThat(payment.userId()).isEqualTo(USER_ID);
        assertThat(paymentRepository.findById(payment.id())).isPresent();
        assertThat(mongoTemplate.getCollection("payments").find().first().get("payment_amount"))
                .isInstanceOf(Decimal128.class);
        OutboxEvent event = mongoTemplate.findAll(OutboxEvent.class).getFirst();
        assertThat(event.getPaymentCreated()).isEqualTo(new CreatePaymentEvent(UUID.fromString(event.getId()),
                "CREATE_PAYMENT", payment.id(), ORDER_ID, USER_ID, expected.name(), payment.paymentAmount(),
                4L, payment.timestamp(), 1));
        RANDOM_NUMBER_API.verify(getRequestedFor(urlPathEqualTo(ORDER_PATH))
                .withHeader(HttpHeaders.AUTHORIZATION, equalTo(token)));
    }

    @ParameterizedTest
    @CsvSource({"503,unavailable", "200,garbage", "200,101"})
    void retriesTechnicalAndInvalidRandomResponses(int code, String body) throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(code, body);
        UUID key = UUID.randomUUID();
        String token = bearer(USER_ID, "USER");
        create(key, ORDER_ID, token)
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.detail").value(containsString("Retry")));
        assertThat(paymentRepository.count()).isZero();
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).isEmpty();

        stubRandom(200, "2");
        assertThat(expectCreated(key, ORDER_ID, token).status()).isEqualTo(SUCCESS);
    }

    @Test
    void rejectsMissingForeignAndUnpayableOrdersBeforeCallingRandomApi() throws Exception {
        String token = bearer(USER_ID, "ADMIN");
        create(UUID.randomUUID(), ORDER_ID, token).andExpect(status().isNotFound());
        stubOrder(OTHER_USER_ID, "NEW");
        create(UUID.randomUUID(), ORDER_ID, token).andExpect(status().isForbidden());
        stubOrder(USER_ID, "CANCELLED");
        create(UUID.randomUUID(), ORDER_ID, token).andExpect(status().isConflict());

        assertThat(paymentRepository.count()).isZero();
        RANDOM_NUMBER_API.verify(0, getRequestedFor(urlPathEqualTo(RANDOM_NUMBER_PATH)));
    }

    @Test
    void validatesRequestAndRequiresAuthentication() throws Exception {
        UUID key = UUID.randomUUID();
        String token = bearer(USER_ID, "USER");
        create(key, -1L, token).andExpect(status().isBadRequest());
        mvc.perform(post(PAYMENTS_PATH).header(HttpHeaders.AUTHORIZATION, token)
                        .header("Idempotency-Key", " ").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":42}"))
                .andExpect(status().isBadRequest());
        for (String body : List.of("{}", "{\"orderId\":42,\"userId\":8}",
                "{\"orderId\":42,\"status\":\"SUCCESS\"}")) {
            mvc.perform(post(PAYMENTS_PATH).header(HttpHeaders.AUTHORIZATION, token)
                            .header("Idempotency-Key", key).contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest());
        }
        mvc.perform(post(PAYMENTS_PATH).header(HttpHeaders.AUTHORIZATION, token)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"orderId\":42}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post(PAYMENTS_PATH)).andExpect(status().isUnauthorized());
    }

    @Test
    void replaysTheSameKeyEvenIfTheOrderIsNowPaidAndRejectsChangedContent() throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(200, "2");
        UUID key = UUID.randomUUID();
        String token = bearer(USER_ID, "USER");
        PaymentResponse first = expectCreated(key, ORDER_ID, token);
        stubOrder(USER_ID, "PAID");
        assertThat(expectCreated(key, ORDER_ID, token)).isEqualTo(first);
        create(key, ORDER_ID + 1, token).andExpect(status().isConflict());
        RANDOM_NUMBER_API.verify(1, getRequestedFor(urlPathEqualTo(RANDOM_NUMBER_PATH)));
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).hasSize(1);
    }

    @Test
    void allowsANewKeyAfterFailureAndRejectsAnotherSuccess() throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(200, "3");
        String token = bearer(USER_ID, "USER");
        assertThat(expectCreated(UUID.randomUUID(), ORDER_ID, token).status()).isEqualTo(FAILED);
        stubRandom(200, "2");
        assertThat(expectCreated(UUID.randomUUID(), ORDER_ID, token).status()).isEqualTo(SUCCESS);
        create(UUID.randomUUID(), ORDER_ID, token).andExpect(status().isConflict());
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).hasSize(2);
        RANDOM_NUMBER_API.verify(2, getRequestedFor(urlPathEqualTo(RANDOM_NUMBER_PATH)));
    }

    @Test
    void concurrentRequestsWithTheSameKeyReturnTheSamePayment() throws Exception {
        UUID key = UUID.randomUUID();
        String token = bearer(USER_ID, "USER");
        stubOrder(USER_ID, "NEW");
        RANDOM_NUMBER_API.stubFor(com.github.tomakehurst.wiremock.client.WireMock
                .get(urlPathEqualTo(RANDOM_NUMBER_PATH)).willReturn(ok("2").withFixedDelay(250)));
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> {
                start.await();
                return expectCreated(key, ORDER_ID, token);
            });
            var second = executor.submit(() -> {
                start.await();
                return expectCreated(key, ORDER_ID, token);
            });
            start.countDown();
            assertThat(first.get(15, TimeUnit.SECONDS)).isEqualTo(second.get(15, TimeUnit.SECONDS));
        }
        assertThat(paymentRepository.count()).isEqualTo(1);
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).hasSize(1);
    }

    @Test
    void concurrentRequestsWithDifferentKeysCannotBothSucceed() throws Exception {
        String token = bearer(USER_ID, "USER");
        stubOrder(USER_ID, "NEW");
        RANDOM_NUMBER_API.stubFor(com.github.tomakehurst.wiremock.client.WireMock
                .get(urlPathEqualTo(RANDOM_NUMBER_PATH)).willReturn(ok("2").withFixedDelay(250)));
        CountDownLatch start = new CountDownLatch(1);
        Callable<Integer> request = () -> {
            start.await();
            return create(UUID.randomUUID(), ORDER_ID, token).andReturn().getResponse().getStatus();
        };
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(request);
            var second = executor.submit(request);
            start.countDown();
            assertThat(List.of(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(201, 409);
        }
        assertThat(paymentRepository.count()).isEqualTo(1);
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).hasSize(1);
    }

    @Test
    void rollsBackBothInsertsWhenTheTransactionFails() throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(200, "2");
        UUID key = UUID.randomUUID();
        String token = bearer(USER_ID, "USER");
        doAnswer(call -> {
            call.callRealMethod();
            throw new IllegalStateException("Outbox persistence failure");
        }).when(outbox).insert(any(OutboxEvent.class));

        assertThatThrownBy(() -> create(key, ORDER_ID, token)).hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(paymentRepository.count()).isZero();
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).isEmpty();

        reset(outbox);
        expectCreated(key, ORDER_ID, token);
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).hasSize(1);
    }

    @Test
    void returnsServiceUnavailableAfterTransientMongoRetriesAreExhausted() throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(200, "2");
        MongoException failure = new MongoException("Write conflict");
        failure.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
        doThrow(failure).when(outbox).insert(any(OutboxEvent.class));

        create(UUID.randomUUID(), ORDER_ID, bearer(USER_ID, "USER"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.detail").value("Could not save payment. Retry with the same Idempotency-Key"));

        assertThat(paymentRepository.count()).isZero();
        assertThat(mongoTemplate.findAll(OutboxEvent.class)).isEmpty();
        RANDOM_NUMBER_API.verify(1, getRequestedFor(urlPathEqualTo(RANDOM_NUMBER_PATH)));
    }

    @Test
    void retriesKafkaWithTheStoredEventIdAndOrderKey() throws Exception {
        stubOrder(USER_ID, "NEW");
        stubRandom(200, "2");
        expectCreated(UUID.randomUUID(), ORDER_ID, bearer(USER_ID, "USER"));
        CreatePaymentEvent stored = mongoTemplate.findAll(OutboxEvent.class).getFirst().getPaymentCreated();
        doReturn(CompletableFuture.failedFuture(new TimeoutException("Lost acknowledgement")))
                .when(producer).publish(stored);
        OutboxPublisher publisher = new OutboxPublisher(outbox, producer);
        publisher.publishPendingEvents();
        OutboxEvent pending = mongoTemplate.findAll(OutboxEvent.class).getFirst();
        assertThat(pending.getPaymentCreated()).isEqualTo(stored);
        assertThat(pending.getAttemptCount()).isEqualTo(1);
        assertThat(pending.getLastError()).isNotBlank();
        reset(producer);

        TopicPartition partition = new TopicPartition(TOPIC, 0);
        try (var consumer = new KafkaConsumer<String, String>(
                Map.of("bootstrap.servers", broker.getBootstrapServers(), "enable.auto.commit", false),
                new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seekToEnd(List.of(partition));
            consumer.position(partition, Duration.ofSeconds(10));
            mongoTemplate.getCollection("outbox_events").updateMany(new Document(),
                    new Document("$set", new Document("availableAt", Date.from(Instant.now().minusSeconds(1)))));
            publisher.publishPendingEvents();
            var records = await().atMost(Duration.ofSeconds(15)).until(
                    () -> consumer.poll(Duration.ofMillis(200)), result -> !result.isEmpty());
            var message = records.iterator().next();
            assertThat(message.key()).isEqualTo(ORDER_ID.toString());
            assertThat(objectMapper.readValue(message.value(), CreatePaymentEvent.class)).isEqualTo(stored);
            OutboxEvent sent = mongoTemplate.findAll(OutboxEvent.class).getFirst();
            assertThat(sent.getStatus()).isEqualTo(OutboxEvent.Status.SENT);
            assertThat(sent.getAttemptCount()).isEqualTo(2);
        }
        RANDOM_NUMBER_API.verify(1, getRequestedFor(urlPathEqualTo(RANDOM_NUMBER_PATH)));
    }

    private ResultActions create(UUID key, Long orderId, String token) throws Exception {
        return mvc.perform(post(PAYMENTS_PATH).header(HttpHeaders.AUTHORIZATION, token)
                .header("Idempotency-Key", key).contentType(MediaType.APPLICATION_JSON)
                .content("{\"orderId\":" + orderId + "}"));
    }

    private PaymentResponse expectCreated(UUID key, Long orderId, String token) throws Exception {
        byte[] response = create(key, orderId, token).andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray();
        return objectMapper.readValue(response, PaymentResponse.class);
    }

    private void stubOrder(Long ownerId, String state) {
        RANDOM_NUMBER_API.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(urlPathEqualTo(ORDER_PATH))
                .willReturn(okJson("""
                        {"order":{"id":42,"userId":%d,"status":"%s","totalPrice":12.50,"paymentRevision":4}}
                        """.formatted(ownerId, state))));
    }

    private void stubRandom(int status, String body) {
        RANDOM_NUMBER_API.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(urlPathEqualTo(RANDOM_NUMBER_PATH))
                .willReturn(aResponse().withStatus(status).withBody(body)));
    }

    @Test
    void searchesPaymentsWithinUserAccess() throws Exception {
        paymentRepository.insert(List.of(
                payment(ORDER_ID, USER_ID, SUCCESS, FROM, "12.50"),
                payment(ORDER_ID, OTHER_USER_ID, FAILED, FROM, "20.00"),
                payment(ORDER_ID + 1, OTHER_USER_ID, SUCCESS, FROM, "20.00")));

        mvc.perform(get(PAYMENTS_PATH).param("orderId", ORDER_ID.toString())
                        .header(HttpHeaders.AUTHORIZATION, bearer(USER_ID, "USER")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].userId").value(USER_ID.intValue()));

        mvc.perform(get(PAYMENTS_PATH).param("status", "SUCCESS")
                        .header(HttpHeaders.AUTHORIZATION, bearer(USER_ID, "ADMIN")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));

        mvc.perform(get(PAYMENTS_PATH).param("userId", OTHER_USER_ID.toString())
                        .header(HttpHeaders.AUTHORIZATION, bearer(USER_ID, "USER")))
                .andExpect(status().isForbidden());

        mvc.perform(get(PAYMENTS_PATH).param("userId", OTHER_USER_ID.toString())
                        .header(HttpHeaders.AUTHORIZATION, bearer(USER_ID, "ADMIN")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[*].userId").value(contains(OTHER_USER_ID.intValue(), OTHER_USER_ID.intValue())));
    }

    @Test
    void calculatesSuccessfulPaymentTotalsForRequestedPeriod() throws Exception {
        paymentRepository.insert(List.of(
                payment(1L, USER_ID, SUCCESS, FROM.minusSeconds(1), "100.00"),
                payment(2L, USER_ID, SUCCESS, FROM, "10.00"),
                payment(3L, USER_ID, SUCCESS, FROM.plusSeconds(1), "2.50"),
                payment(4L, USER_ID, FAILED, FROM, "100.00"),
                payment(5L, USER_ID, SUCCESS, TO, "100.00"),
                payment(6L, OTHER_USER_ID, SUCCESS, FROM, "20.00")));

        assertThat(readTotal("/totals/me", USER_ID, "USER", FROM, TO)).isEqualByComparingTo("12.50");
        assertThat(readTotal("/totals/me", USER_ID, "USER", TO.plusSeconds(1), TO.plusSeconds(2))).isZero();
        assertThat(readTotal("/totals", USER_ID, "ADMIN", FROM, TO)).isEqualByComparingTo("32.50");

        requestTotal("/totals", USER_ID, "USER", FROM, TO).andExpect(status().isForbidden());
        requestTotal("/totals/me", USER_ID, "USER", TO, FROM).andExpect(status().isBadRequest());
        mvc.perform(get(PAYMENTS_PATH)).andExpect(status().isUnauthorized());
    }

    private BigDecimal readTotal(String path, Long userId, String role, Instant from, Instant to) throws Exception {
        String body = requestTotal(path, userId, role, from, to)
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readValue(body, PaymentTotalResponse.class).total();
    }

    private ResultActions requestTotal(String path, Long userId, String role, Instant from, Instant to) throws Exception {
        return mvc.perform(get(PAYMENTS_PATH + path)
                .header(HttpHeaders.AUTHORIZATION, bearer(userId, role))
                .param("from", from.toString())
                .param("to", to.toString()));
    }

    private Payment payment(Long orderId, Long userId, PaymentStatus status, Instant timestamp, String amount) {
        Payment payment = new Payment();
        payment.setOrderId(orderId);
        payment.setUserId(userId);
        payment.setStatus(status);
        payment.setTimestamp(timestamp);
        payment.setPaymentAmount(new BigDecimal(amount));
        return payment;
    }

    private String bearer(Long userId, String role) {
        return "Bearer " + Jwts.builder()
                .subject(userId.toString())
                .claim("role", role)
                .claim("type", "access")
                .expiration(Date.from(Instant.now().plusSeconds(60)))
                .signWith(JWT_KEY)
                .compact();
    }
}
