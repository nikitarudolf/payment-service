package com.innowise.payment_service.controller;

import com.innowise.payment_service.dto.CreatePaymentRequest;
import com.innowise.payment_service.dto.PaymentResponse;
import com.innowise.payment_service.dto.PaymentTotalResponse;
import com.innowise.payment_service.entity.PaymentStatus;
import com.innowise.payment_service.service.PaymentService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PaymentResponse create(@Valid @RequestBody CreatePaymentRequest request,
                                  @AuthenticationPrincipal Long currentUserId,
                                  @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 128) String idempotencyKey,
                                  @RequestHeader(HttpHeaders.AUTHORIZATION) String authorization) {
        return paymentService.create(request, currentUserId, idempotencyKey, authorization);
    }

    @GetMapping
    public List<PaymentResponse> findPayments(@AuthenticationPrincipal Long currentUserId,
                                               Authentication authentication,
                                               @RequestParam(required = false) @Positive Long userId,
                                               @RequestParam(required = false) @Positive Long orderId,
                                               @RequestParam(required = false) PaymentStatus status) {
        boolean admin = authentication.getAuthorities().stream()
                .anyMatch(authority -> "ROLE_ADMIN".equals(authority.getAuthority()));
        return paymentService.findPayments(currentUserId, admin, userId, orderId, status);
    }

    @GetMapping("/totals/me")
    public PaymentTotalResponse totalForCurrentUser(@AuthenticationPrincipal Long currentUserId,
                                                     @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                                                     @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        return new PaymentTotalResponse(paymentService.getTotalForCurrentUser(currentUserId, from, to));
    }

    @GetMapping("/totals")
    public PaymentTotalResponse totalForAllUsers(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        return new PaymentTotalResponse(paymentService.getTotalForAllUsers(from, to));
    }
}
