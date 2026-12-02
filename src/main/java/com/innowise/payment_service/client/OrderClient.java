package com.innowise.payment_service.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.innowise.payment_service.exception.OrderNotFoundException;
import com.innowise.payment_service.exception.PaymentAccessDeniedException;
import com.innowise.payment_service.exception.PaymentDependencyException;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.math.BigDecimal;

@Component
@RequiredArgsConstructor
public class OrderClient {

    private final RestClient orderRestClient;

    public OrderSnapshot getOrder(Long orderId, String authorization) {
        try {
            OrderResponse response = orderRestClient.get()
                    .uri("/api/v1/orders/{id}", orderId)
                    .header(HttpHeaders.AUTHORIZATION, authorization)
                    .retrieve().body(OrderResponse.class);
            OrderSnapshot order = response == null ? null : response.order();
            if (order == null || !orderId.equals(order.id()) || order.userId() == null
                    || order.status() == null || order.totalPrice() == null
                    || order.paymentRevision() == null || order.paymentRevision() < 0) {
                throw new RestClientException("Order Service returned an incomplete order");
            }
            return order;
        } catch (HttpClientErrorException.NotFound ex) {
            throw new OrderNotFoundException("Order not found", ex);
        } catch (HttpClientErrorException.Forbidden ex) {
            throw new PaymentAccessDeniedException("Order access denied", ex);
        } catch (RestClientException ex) {
            throw new PaymentDependencyException("Could not verify order. Retry the request", ex);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record OrderResponse(OrderSnapshot order) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record OrderSnapshot(Long id, Long userId, String status, BigDecimal totalPrice, Long paymentRevision) {
    }
}
