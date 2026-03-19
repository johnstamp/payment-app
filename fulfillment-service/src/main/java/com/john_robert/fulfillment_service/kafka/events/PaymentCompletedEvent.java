package com.john_robert.fulfillment_service.kafka.events;

public record PaymentCompletedEvent(String orderId, String paymentId) {
}
