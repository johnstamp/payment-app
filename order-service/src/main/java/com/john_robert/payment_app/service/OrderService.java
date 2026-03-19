package com.john_robert.payment_app.service;

import com.john_robert.payment_app.domain.Order;
import com.john_robert.payment_app.domain.OrderStatus;
import com.john_robert.payment_app.kafka.events.CreateOrderEvent;
import com.john_robert.payment_app.repository.OrderRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;


@Slf4j
@Service
public class OrderService {
    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, CreateOrderEvent> kafkaTemplate;

    public void handlePaymentCompleted(String orderId, String paymentId) {
        Order order = orderRepository.findById(UUID.fromString(orderId))
                .orElseThrow(() -> new RuntimeException("Order not found"));

        if (order.getStatus() != OrderStatus.PENDING) {
            log.warn("Invalid state transition - expected PENDING, got {}", order.getStatus());
            throw new IllegalStateException("Cannot process payment completion from state: " + order.getStatus());
        }

        order.setStatus(OrderStatus.PAYMENT_COMPLETED);
        orderRepository.save(order);

        log.info("Order {} payment completed {}", orderId, paymentId);
    }

    public void handleFulfillmentCompleted(String orderId, String fulfillmentId) {

        Order order = orderRepository.findById(UUID.fromString(orderId))
                .orElseThrow(() -> new RuntimeException("Order not found"));

        if (order.getStatus() != OrderStatus.PAYMENT_COMPLETED) {
            log.warn("Invalid state transition - expected PAYMENT_COMPLETED, got {}", order.getStatus());
            throw new IllegalStateException("Cannot complete fulfillment from state: " + order.getStatus());
        }

        order.setStatus(OrderStatus.COMPLETED);
        orderRepository.save(order);

        log.info("Order {} Fulfillment completed {}", orderId, fulfillmentId);

    }
    public void handlePaymentFailure(String orderId, String reason) {
        Order order = orderRepository.findById(UUID.fromString(orderId))
                .orElseThrow(() -> new RuntimeException("Order not found"));

        order.setStatus(OrderStatus.PAYMENT_FAILED);
        orderRepository.save(order);

        log.info("Order {} payment failed for reason  {}", orderId, reason);
    }

    public Order createOder(String customerId) {

        Order orderEntity = new Order();
        orderEntity.setCustomerId(customerId);
        orderEntity.setOrderId(UUID.randomUUID());
        orderEntity.setStatus(OrderStatus.PENDING);

        Order savedOrder = orderRepository.save(orderEntity);
        CreateOrderEvent orderCreated = new CreateOrderEvent(savedOrder.getOrderId().toString(), savedOrder.getCustomerId(), "PENDING");
        kafkaTemplate.send("order-created", orderCreated.orderId(), orderCreated);
        log.info("Order created event published: {}", savedOrder);

        return savedOrder;
    }

    public Optional<OrderStatus> getOrderStatus(String orderId) {
        Optional<Order> order = orderRepository.findById(UUID.fromString(orderId));

        if (order.isEmpty()) {
            log.warn("Order not found for orderId: {}", orderId);
            return Optional.empty();
        }

        return Optional.of(order.get().getStatus());
    }
}
