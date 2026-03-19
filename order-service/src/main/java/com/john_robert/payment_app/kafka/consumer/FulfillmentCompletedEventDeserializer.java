package com.john_robert.payment_app.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.john_robert.payment_app.kafka.events.FulfillmentCompletedEvent;
import com.john_robert.payment_app.kafka.events.PaymentCompletedEvent;
import org.apache.kafka.common.serialization.Deserializer;

public class FulfillmentCompletedEventDeserializer implements Deserializer<FulfillmentCompletedEvent> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public FulfillmentCompletedEvent deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, FulfillmentCompletedEvent.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize", e);
        }

    }
}
