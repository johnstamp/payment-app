package com.john_robert.payment_app.controller;

import com.john_robert.payment_app.domain.OrderStatus;
import com.john_robert.payment_app.kafka.events.CreateOrderEvent;
import com.john_robert.payment_app.domain.Order;
import com.john_robert.payment_app.controller.dto.CreateOrderRequest;
import com.john_robert.payment_app.controller.dto.OrderDTO;
import com.john_robert.payment_app.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Optional;

@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @Autowired
    private OrderService orderService;

    @PostMapping
    public ResponseEntity<OrderDTO> createOrder(@RequestBody CreateOrderRequest request) {

        Order savedOrder = orderService.createOder(request.customerId());

        OrderDTO order = new OrderDTO(savedOrder.getCustomerId(), savedOrder.getOrderId(), savedOrder.getStatus().toString());

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(order);
    }

    @GetMapping("/{orderId}/status")
    public ResponseEntity<?> getOrderStatus(@PathVariable String orderId) {
        log.info("Get order status for orderId: {}", orderId);

        try {
            Optional<OrderStatus> orderStatus = orderService.getOrderStatus(orderId);

            if (orderStatus.isEmpty()) {
                return ResponseEntity.notFound().build();
            }

            return ResponseEntity.ok(orderStatus.get());
        } catch (IllegalArgumentException e) {
            log.error("Invalid UUID format for orderId: {}", orderId);
            return ResponseEntity.badRequest().body("Invalid order ID format");
        }
    }

}
