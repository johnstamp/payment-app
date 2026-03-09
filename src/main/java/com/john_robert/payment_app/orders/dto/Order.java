package com.john_robert.payment_app.orders.dto;

import java.util.UUID;

public record Order(UUID customerId, String orderId, String status) {}
