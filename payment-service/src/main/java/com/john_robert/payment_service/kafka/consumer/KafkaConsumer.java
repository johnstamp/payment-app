package com.john_robert.payment_service.kafka.consumer;

import com.john_robert.payment_service.kafka.events.OrderCreatedEvent;
import com.john_robert.payment_service.kafka.events.PaymentFailedEvent;
import com.john_robert.payment_service.kafka.events.PaymentSuccessfulEvent;
import com.john_robert.payment_service.repository.PaymentRepository;
import com.john_robert.payment_service.domain.Payment;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.UUID;

@Slf4j
@Service
public class KafkaConsumer {

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "order-created", groupId = "${spring.kafka.consumer.group-id}")
    public void listenGroupFoo(OrderCreatedEvent message) {
        System.out.println("Received Message in group payment deserialized: " + message);
        // Check if payment already exists (idempotency)
        if (paymentRepository.existsByOrderId(message.orderId())) {
            log.info("Payment already processed for order: {}", message.orderId());
            return;
        }

        // Simulate failure - if customerId starts with "fail", reject payment
        if (message.customerId().startsWith("fail")) {
            kafkaTemplate.send("payment-failed", message.orderId(),
                    new PaymentFailedEvent(message.orderId(), "Payment rejected - insufficient funds"));
            log.info("Payment failed for order: {}", message.orderId());
            return;
        }

        // Create payment
        Payment payment = new Payment();
        payment.setId(UUID.randomUUID().toString());
        payment.setOrderId(message.orderId());
        payment.setCustomerId(message.customerId());
        payment.setStatus("COMPLETED");
        payment.setAmount(new BigDecimal("100.00")); // hardcode for now

        paymentRepository.save(payment);
        // TODO: publish payment-completed event
        kafkaTemplate.send("payment-completed", payment.getOrderId(), new PaymentSuccessfulEvent(message.orderId(), payment.getId()));
        log.info("Payment processed for order: {}", message.orderId());
    }
}
