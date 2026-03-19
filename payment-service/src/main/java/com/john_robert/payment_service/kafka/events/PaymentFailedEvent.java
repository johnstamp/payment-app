package com.john_robert.payment_service.kafka.events;

public record PaymentFailedEvent(String orderId,
                                 String reason) {
}
