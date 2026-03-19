package com.john_robert.payment_app.controller;

import com.john_robert.payment_app.domain.OrderStatus;
import com.john_robert.payment_app.kafka.events.CreateOrderEvent;
import com.john_robert.payment_app.repository.OrderRepository;
import com.john_robert.payment_app.domain.Order;
import com.john_robert.payment_app.controller.dto.CreateOrderRequest;
import com.john_robert.payment_app.controller.dto.OrderDTO;
import com.john_robert.payment_app.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.repository.query.Param;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.Optional;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @Autowired
    private OrderRepository orderRepository;


    @Autowired
    private OrderService orderService;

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
        orderEntity.setStatus(OrderStatus.PENDING);

        Order savedOrder = orderRepository.save(orderEntity);
        OrderDTO order = new OrderDTO(savedOrder.getCustomerId(), savedOrder.getOrderId(), savedOrder.getStatus().toString());
        CreateOrderEvent orderCreated = new CreateOrderEvent(orderEntity.getOrderId().toString(),orderEntity.getCustomerId(),"PENDING");
        kafkaTemplate.send("order-created",orderEntity.getOrderId().toString(),orderCreated);
        log.info("Order created event published: {}", orderCreated);
        return ResponseEntity.ok(order);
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
