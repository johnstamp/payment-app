package com.john_robert.payment_app.orders;

import com.john_robert.payment_app.orders.dto.CreateOrderRequest;
import com.john_robert.payment_app.orders.dto.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @PostMapping
    public ResponseEntity<Order> createOrder(@RequestBody CreateOrderRequest request) {
        // Just hardcode a response for now
        Order order = new Order(UUID.randomUUID(), request.customerId(), "PENDING");
        return ResponseEntity.ok(order);
    }
}
