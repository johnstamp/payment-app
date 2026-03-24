package com.john_robert.payment_app.kafka.producer;

import com.john_robert.payment_app.kafka.events.CreateOrderEvent;
import com.john_robert.payment_app.kafka.events.RefundPaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class KafkaProducerAdapter {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;


    public void sendFulfillmentFailedEvent(String orderId, String paymentid, String reason) {

        kafkaTemplate.send("refund-payment", orderId,
                new RefundPaymentEvent(orderId, paymentid, "Fulfillment failed"));
        log.info("Published refund-payment for order: {}", orderId);

    }
    public void sendOrderCreatedEvent(String orderId, String customerId) {

        CreateOrderEvent orderCreated = new CreateOrderEvent(orderId, customerId, "PENDING");
        kafkaTemplate.send("order-created", orderCreated.orderId(), orderCreated);
        log.info("Order created event published: {}", orderCreated);
    }
}
