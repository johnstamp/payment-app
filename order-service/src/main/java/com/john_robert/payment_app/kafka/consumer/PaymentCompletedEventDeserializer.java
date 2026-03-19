package com.john_robert.payment_app.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.john_robert.payment_app.kafka.events.PaymentCompletedEvent;
import org.apache.kafka.common.serialization.Deserializer;

public class PaymentCompletedEventDeserializer implements Deserializer<PaymentCompletedEvent> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public PaymentCompletedEvent deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, PaymentCompletedEvent.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize", e);
        }

    }
}
