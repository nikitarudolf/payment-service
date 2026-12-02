package com.innowise.payment_service.exception;

public class PaymentDependencyException extends RuntimeException {

    public PaymentDependencyException(String message, Throwable cause) {
        super(message, cause);
    }
}
