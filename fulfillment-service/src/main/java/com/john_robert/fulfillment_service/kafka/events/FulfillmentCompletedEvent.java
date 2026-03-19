package com.john_robert.fulfillment_service.kafka.events;

public record FulfillmentCompletedEvent(String orderId, String fulfillmentId) {
}
