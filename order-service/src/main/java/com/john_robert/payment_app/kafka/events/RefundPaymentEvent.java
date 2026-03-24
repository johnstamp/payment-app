package com.john_robert.payment_app.kafka.events;

public record RefundPaymentEvent(String orderId, String paymentId, String reason) {
}
