package com.john_robert.payment_app.domain;

public enum OrderStatus {
    PENDING,
    PAYMENT_PROCESSING,
    PAYMENT_COMPLETED,
    FULFILLMENT_PROCESSING,
    COMPLETED,
    PAYMENT_FAILED,
    FULFILLMENT_FAILED
}
