package com.john_robert.payment_app.kafka.consumer;

import com.john_robert.payment_app.kafka.events.FulfillmentCompletedEvent;
import com.john_robert.payment_app.kafka.events.FulfillmentFailedEvent;
import com.john_robert.payment_app.kafka.events.PaymentCompletedEvent;
import com.john_robert.payment_app.kafka.events.PaymentFailedEvent;
import com.john_robert.payment_app.repository.OrderRepository;
import com.john_robert.payment_app.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderEventListener {

    @Autowired
    private OrderService orderService;

    @KafkaListener(topics = "payment-completed",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "paymentListenerContainerFactory")
    public void listenPaymentCompleted(PaymentCompletedEvent paymentCompletedEvent) {
        log.info("Order service received Message in group payment deserialized: {}", paymentCompletedEvent);

        orderService.handlePaymentCompleted(paymentCompletedEvent.orderId(), paymentCompletedEvent.paymentId());
    }
    @KafkaListener(topics = "payment-failed",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "paymentFailedListenerContainerFactory")
    public void listenPaymentCompleted(PaymentFailedEvent paymentFailedEvent) {
        log.info("Order service received Message in group payment deserialized failure: {}", paymentFailedEvent);

        orderService.handlePaymentFailure(paymentFailedEvent.orderId(),paymentFailedEvent.reason());
    }

    @KafkaListener(topics = "fulfillment-completed",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "fulfillmentListenerContainerFactory")
    public void listenFulfillmentCompleted(FulfillmentCompletedEvent fulfillmentCompletedEvent) {

        log.info("Order Service received Message in group fulfillment deserialized: {}", fulfillmentCompletedEvent);
        orderService.handleFulfillmentCompleted(fulfillmentCompletedEvent.orderId(), fulfillmentCompletedEvent.fulfillmentId());
    }
    @KafkaListener(topics = "fulfillment-failed",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "fulfillmentFailedListenerContainerFactory")
    public void listenFulfillmentFailed(FulfillmentFailedEvent fulfillmentfailedEvent) {

        log.info("Order Service received Message in group fulfillment deserialized: {}", fulfillmentfailedEvent);
        orderService.handleFulfillmentFailed(fulfillmentfailedEvent.orderId(), fulfillmentfailedEvent.paymentId(), fulfillmentfailedEvent.reason());
    }



}
