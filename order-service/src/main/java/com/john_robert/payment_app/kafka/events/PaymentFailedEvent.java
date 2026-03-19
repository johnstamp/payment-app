package com.john_robert.payment_app.kafka.events;

public record PaymentFailedEvent(String orderId,
                                 String reason) {
}
