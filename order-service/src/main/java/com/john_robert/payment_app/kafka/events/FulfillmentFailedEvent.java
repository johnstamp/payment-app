package com.john_robert.payment_app.kafka.events;

public record FulfillmentFailedEvent(String orderId, String paymentId,String reason) {
}

