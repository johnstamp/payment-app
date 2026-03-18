package com.john_robert.payment_service.events.dtos;


public record PaymentSuccessfulEvent(String orderId, String paymentId) {
}
