package com.innowise.payment_service.exception;

public class PaymentConflictException extends RuntimeException {

    public PaymentConflictException(String message) {
        super(message);
    }

    public PaymentConflictException(String message, Throwable cause) {
        super(message, cause);
    }
}
