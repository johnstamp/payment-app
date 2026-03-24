package com.john_robert.fulfillment_service.kafka.consumer;

import com.john_robert.fulfillment_service.domain.Fulfillment;
import com.john_robert.fulfillment_service.kafka.events.FulfillmentCompletedEvent;
import com.john_robert.fulfillment_service.kafka.events.FulfillmentFailedEvent;
import com.john_robert.fulfillment_service.kafka.events.PaymentCompletedEvent;
import com.john_robert.fulfillment_service.repository.FulfillmentRepository;
import com.john_robert.fulfillment_service.services.FulfillmentAdapterService;
import com.john_robert.fulfillment_service.services.FulfillmentException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Slf4j
@Service
public class KafkaConsumer {

    @Autowired
    private FulfillmentRepository fulfillmentRepository;

    @Autowired
    private FulfillmentAdapterService fulfillmentAdapterService;
    @Autowired
    private KafkaTemplate<String, Object> kafkaFulfillmentTemplate;

    @KafkaListener(topics = "payment-completed", groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "paymentListenerContainerFactory")
    public void actionPaymentCompletionEvent(PaymentCompletedEvent event) {
        log.info("Payment completed message: {}", event);
        Fulfillment fulfillment = new Fulfillment();
        fulfillment.setId(UUID.randomUUID().toString());
        fulfillment.setOrderId(event.orderId());
        fulfillment.setPaymentId(event.paymentId());
        fulfillment.setStatus("CREATED");

        fulfillmentRepository.save(fulfillment);

        try {
            fulfillmentAdapterService.processFulfillment(fulfillment.getOrderId(), fulfillment.getPaymentId(), fulfillment.getId());
        } catch (FulfillmentException e) {
            kafkaFulfillmentTemplate.send("fulfillment-failed", event.orderId(),
                    new FulfillmentFailedEvent(event.orderId(), event.paymentId(), "Out of stock"));
            log.info("Fulfillment failed for order: {}", event.orderId());
            fulfillment.setStatus("FAILED");
            fulfillmentRepository.save(fulfillment);
            return;
        }

        fulfillment.setStatus("COMPLETED");

        fulfillmentRepository.save(fulfillment);

        log.info("Fulfillment created for order: {}", event.orderId());


        kafkaFulfillmentTemplate.send("fulfillment-completed", fulfillment.getOrderId(), new FulfillmentCompletedEvent(event.orderId(), fulfillment.getId()));
        log.info("Fulfillment event fired for fulfillment: {}", fulfillment);
    }
}
