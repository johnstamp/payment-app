package com.john_robert.fulfillment_service.kafka.events;

public record FulfillmentFailedEvent(String orderId, String paymentId,String reason) {
}
