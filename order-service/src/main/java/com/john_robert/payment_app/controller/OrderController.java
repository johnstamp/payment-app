package com.john_robert.payment_app.controller;

import com.john_robert.payment_app.kafka.events.CreateOrderEvent;
import com.john_robert.payment_app.repository.OrderRepository;
import com.john_robert.payment_app.domain.Order;
import com.john_robert.payment_app.controller.dto.CreateOrderRequest;
import com.john_robert.payment_app.controller.dto.OrderDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, CreateOrderEvent> kafkaTemplate;

    public OrderController(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @PostMapping
    public ResponseEntity<OrderDTO> createOrder(@RequestBody CreateOrderRequest request) {
        // Just hardcode a response for now

        Order orderEntity = new Order();
        orderEntity.setCustomerId(request.customerId());
        orderEntity.setOrderId(UUID.randomUUID());
        orderEntity.setStatus("PENDING");

        Order savedOrder = orderRepository.save(orderEntity);
        OrderDTO order = new OrderDTO(savedOrder.getCustomerId(), savedOrder.getOrderId(), savedOrder.getStatus());
        CreateOrderEvent orderCreated = new CreateOrderEvent(orderEntity.getOrderId().toString(),orderEntity.getCustomerId(),"PENDING");
        kafkaTemplate.send("order-created",orderEntity.getOrderId().toString(),orderCreated);
        log.info("Order created event published: {}", orderCreated);
        return ResponseEntity.ok(order);
    }
}
