package com.john_robert.payment_app.events;

public record CreateOrderEvent(String orderId, String customerId, String status) {
}
