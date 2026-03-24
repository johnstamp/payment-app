package com.john_robert.payment_app.kafka.consumer;

import com.john_robert.payment_app.kafka.events.FulfillmentCompletedEvent;
import com.john_robert.payment_app.kafka.events.FulfillmentFailedEvent;
import com.john_robert.payment_app.kafka.events.PaymentCompletedEvent;
import com.john_robert.payment_app.kafka.events.PaymentFailedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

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
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        return props;
    }


    // Payment Failed Event
    @Bean
    public ConsumerFactory<String, PaymentFailedEvent> paymentFailedConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, PaymentFailedEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentFailedEvent> paymentFailedListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, PaymentFailedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(paymentFailedConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }

    // Payment Completed Event
    @Bean
    public ConsumerFactory<String, PaymentCompletedEvent> paymentConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, PaymentCompletedEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> paymentListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(paymentConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }

    // Fulfillment Completed Event
    @Bean
    public ConsumerFactory<String, FulfillmentCompletedEvent> fulfillmentConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, FulfillmentCompletedEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, FulfillmentCompletedEvent> fulfillmentListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, FulfillmentCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(fulfillmentConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }

    @Bean
    public ConsumerFactory<String, FulfillmentFailedEvent> fulfillmentFailedConsumerFactory() {
        Map<String, Object> props = commonConsumerConfig();
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, FulfillmentFailedEvent.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, FulfillmentFailedEvent> fulfillmentFailedListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, FulfillmentFailedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(fulfillmentFailedConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }
}

