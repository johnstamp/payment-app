package com.john_robert.payment_service.kafka.events;


public record RefundPaymentEvent(String orderId, String paymentId, String reason) {
}

