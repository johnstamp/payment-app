package com.john_robert.payment_service.kafka.events;

public record OrderCreatedEvent(String orderId, String customerId, String status) {
}
