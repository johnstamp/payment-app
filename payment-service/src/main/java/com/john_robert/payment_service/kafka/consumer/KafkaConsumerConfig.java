package com.john_robert.payment_service.kafka.consumer;

import com.fasterxml.jackson.databind.JsonDeserializer;
import com.john_robert.payment_service.kafka.events.OrderCreatedEvent;
import com.john_robert.payment_service.kafka.events.OrderCreatedEventDeserializer;
import com.john_robert.payment_service.kafka.events.RefundPaymentEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {
    @Value(value = "${spring.kafka.bootstrap-servers}")
    private String bootstrapAddress;

    @Value(value = "${spring.kafka.consumer.group-id}")
    private String groupId;


    private Map<String, Object> commonConsumerConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapAddress);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, org.springframework.kafka.support.serializer.JsonDeserializer.class);
        props.put(org.springframework.kafka.support.serializer.JsonDeserializer.TRUSTED_PACKAGES, "*");
        return props;
    }


    @Bean
    public ConsumerFactory<String, RefundPaymentEvent> refundPaymentConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(org.springframework.kafka.support.serializer.JsonDeserializer.VALUE_DEFAULT_TYPE, RefundPaymentEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }
    @Bean
    public ConsumerFactory<String, OrderCreatedEvent> createOrderConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(org.springframework.kafka.support.serializer.JsonDeserializer.VALUE_DEFAULT_TYPE, OrderCreatedEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> orderCreatedKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(createOrderConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, RefundPaymentEvent> refundPaymentKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, RefundPaymentEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(refundPaymentConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }

}

