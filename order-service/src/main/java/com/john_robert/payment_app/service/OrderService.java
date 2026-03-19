package com.john_robert.payment_app.service;

import com.john_robert.payment_app.domain.Order;
import com.john_robert.payment_app.repository.OrderRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.UUID;


@Slf4j
@Service
public class OrderService {
    @Autowired
    private OrderRepository orderRepository;

    public void handlePaymentCompleted(String orderId, String paymentId) {
        Order order = orderRepository.findById(UUID.fromString(orderId))
                .orElseThrow(() -> new RuntimeException("Order not found"));

        order.setStatus("PAYMENT_COMPLETED");
        orderRepository.save(order);

        log.info("Order {} payment completed {}", orderId, paymentId);
    }

    public void handleFulfillmentCompleted(String orderId, String fulfillmentId) {

        Order order = orderRepository.findById(UUID.fromString(orderId))
                .orElseThrow(() -> new RuntimeException("Order not found"));

        order.setStatus("FULFILLMENT_COMPLETED");
        orderRepository.save(order);

        log.info("Order {} Fulfillment completed {}", orderId, fulfillmentId);

    }
}
