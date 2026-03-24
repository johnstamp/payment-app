package com.john_robert.payment_service.kafka.events;


public record PaymentSuccessfulEvent(String customerId, String orderId, String paymentId) {
}
