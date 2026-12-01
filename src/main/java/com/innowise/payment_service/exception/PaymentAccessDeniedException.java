package com.innowise.payment_service.exception;

public class PaymentAccessDeniedException extends RuntimeException {

    public PaymentAccessDeniedException(String message) {
        super(message);
    }

    public PaymentAccessDeniedException(String message, Throwable cause) {
        super(message, cause);
    }
}
