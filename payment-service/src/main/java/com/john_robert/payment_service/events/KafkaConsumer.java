package com.john_robert.payment_service.events;

import com.john_robert.payment_service.dtos.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumer {

    @KafkaListener(topics = "order-created", groupId = "${spring.kafka.consumer.group-id}")
    public void listenGroupFoo(OrderCreatedEvent message) {
        System.out.println("Received Message in group payment deserialized: " + message);
    }
}
