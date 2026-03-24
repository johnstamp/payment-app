package com.john_robert.payment_service.kafka.consumer;

import com.john_robert.payment_service.kafka.events.OrderCreatedEvent;
import com.john_robert.payment_service.kafka.events.PaymentFailedEvent;
import com.john_robert.payment_service.kafka.events.PaymentSuccessfulEvent;
import com.john_robert.payment_service.kafka.events.RefundPaymentEvent;
import com.john_robert.payment_service.repository.PaymentRepository;
import com.john_robert.payment_service.domain.Payment;
import com.john_robert.payment_service.services.PaymentAdapterService;
import com.john_robert.payment_service.services.PaymentException;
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
    private PaymentAdapterService paymentAdapterService;


    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "order-created", groupId = "payment-service",
            containerFactory = "orderCreatedKafkaListenerContainerFactory")
    public void listenGroupFoo(OrderCreatedEvent message) {
        System.out.println("Received Message in group payment deserialized: " + message);
        // Check if payment already exists (idempotency)
        if (paymentRepository.existsByOrderId(message.orderId())) {
            log.info("Payment already processed for order: {}", message.orderId());
            return;
        }

        // Create payment
        Payment payment = new Payment();
        payment.setId(UUID.randomUUID().toString());
        payment.setOrderId(message.orderId());
        payment.setCustomerId(message.customerId());
        payment.setStatus("CREATED");
        payment.setAmount(new BigDecimal("100.00")); // hardcode for now

        paymentRepository.save(payment);

        // Simulate failure - if customerId starts with "fail", reject payment
        try {
            paymentAdapterService.takePayment(payment.getCustomerId(), payment.getOrderId(),payment.getId(), payment.getAmount());
        }catch (PaymentException e) {
            kafkaTemplate.send("payment-failed", message.orderId(),
                    new PaymentFailedEvent(message.orderId(), "Payment rejected - insufficient funds"));
            log.info("Payment failed for order: {}", message.orderId());
            payment.setStatus("FAILED");
            paymentRepository.save(payment);
            return;
        }


        payment.setStatus("COMPLETED");
        paymentRepository.save(payment);

        // TODO: publish payment-completed event
        kafkaTemplate.send("payment-completed", payment.getOrderId(), new PaymentSuccessfulEvent(payment.getCustomerId(),message.orderId(), payment.getId()));
        log.info("Payment processed for order: {}", message.orderId());
    }

    @KafkaListener(topics = "refund-payment", groupId = "payment-service",
            containerFactory = "refundPaymentKafkaListenerContainerFactory")
    public void handleRefundPayment(RefundPaymentEvent event) {

        Payment payment = paymentRepository.findByOrderId(event.orderId())
                .orElseThrow(() -> new RuntimeException("Payment not found for refund"));

        payment.setStatus("REFUNDED");
        paymentRepository.save(payment);

        log.info("Payment refunded for order: {}", event.orderId());
    }

}
