package com.john_robert.payment_app.orders;

import com.john_robert.payment_app.events.CreateOrderEvent;
import com.john_robert.payment_app.orders.domain.Order;
import com.john_robert.payment_app.orders.dto.CreateOrderRequest;
import com.john_robert.payment_app.orders.dto.OrderDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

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

        kafkaTemplate.send("order-created",new CreateOrderEvent("123","234","PENDING"));
        return ResponseEntity.ok(order);
    }
}
