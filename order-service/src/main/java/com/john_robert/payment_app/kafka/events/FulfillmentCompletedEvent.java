package com.john_robert.payment_app.kafka.events;

public record FulfillmentCompletedEvent(String orderId, String fulfillmentId) {
}
