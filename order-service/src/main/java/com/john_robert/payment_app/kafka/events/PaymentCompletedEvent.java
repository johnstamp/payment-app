package com.john_robert.payment_app.kafka.events;

public record PaymentCompletedEvent(String orderId, String paymentId) {
}
