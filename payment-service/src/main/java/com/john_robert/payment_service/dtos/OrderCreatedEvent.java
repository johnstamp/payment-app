package com.john_robert.payment_service.dtos;

public record OrderCreatedEvent(String orderId, String customerId, String status) {
}
