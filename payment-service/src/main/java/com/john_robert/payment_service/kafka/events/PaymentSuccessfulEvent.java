package com.john_robert.payment_service.kafka.events;


public record PaymentSuccessfulEvent(String orderId, String paymentId) {
}
