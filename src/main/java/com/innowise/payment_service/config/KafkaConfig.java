package com.innowise.payment_service.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    @Bean
    public NewTopic createPaymentTopic(@Value("${app.kafka.topics.create-payment}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).build();
    }
}
