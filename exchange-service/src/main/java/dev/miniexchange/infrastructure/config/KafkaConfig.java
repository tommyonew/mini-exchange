package dev.miniexchange.infrastructure.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ProducerListener;

@Configuration
public class KafkaConfig {

    private static final int PARTITIONS = 4;
    private static final int REPLICAS = 1;

    /** The service creates this topic when it starts. The name stands only here, so an adapter asks for this bean. */
    @Bean
    NewTopic orderCommandTopic() {
        return TopicBuilder.name("order-command").partitions(PARTITIONS).replicas(REPLICAS).build();
    }

    /** Takes the place of the listener of Spring Boot, which logs each row that failed. The timer logs the run once. */
    @Bean
    ProducerListener<Object, Object> silentProducerListener() {
        return new ProducerListener<>() { };
    }

    @Bean
    DefaultErrorHandler orderCommandErrorHandler() {
        return new DefaultErrorHandler();
    }
}
