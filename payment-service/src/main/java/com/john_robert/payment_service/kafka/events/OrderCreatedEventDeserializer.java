package com.john_robert.payment_service.kafka.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;

public class OrderCreatedEventDeserializer implements Deserializer<OrderCreatedEvent> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public OrderCreatedEvent deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, OrderCreatedEvent.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize", e);
        }

    }
}
