package com.john_robert.payment_app.orders.dto;

import java.util.UUID;

public record OrderDTO(String customerId, UUID orderId, String status) {}
