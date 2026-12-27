package dev.miniexchange.infrastructure.config;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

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
    FixedBackOff orderCommandBackOff() {
        return new FixedBackOff(Duration.ofSeconds(1).toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS);
    }

    /**
     * Delivers a failed batch again every second, for ever and after every type of error. The default gives up after
     * some attempts, and after some errors at once (trap T20). Both would skip an accepted order.
     */
    @Bean
    DefaultErrorHandler orderCommandErrorHandler(BackOff orderCommandBackOff) {
        DefaultErrorHandler handler = new RedeliveringErrorHandler(orderCommandBackOff);
        handler.setClassifications(Map.of(), true);
        return handler;
    }

    /** Spring Boot gives this bean to the listener, so it also hears when a consumer has joined the group. */
    @Bean
    ConsumerRestarter orderConsumerRestarter(KafkaListenerEndpointRegistry listeners, TaskScheduler scheduler) {
        return new ConsumerRestarter(listeners, scheduler);
    }

    /** Spring Boot lets this bean change the factory that makes the consumers of the listener. */
    @Bean
    @SuppressWarnings("unchecked")
    DefaultKafkaConsumerFactoryCustomizer orderConsumerEndGuard(KafkaListenerEndpointRegistry listeners) {
        return factory -> ((DefaultKafkaConsumerFactory<Object, Object>) factory)
                .addPostProcessor(new ConsumerEndGuard(listeners));
    }

    /** While the consumers are away, new orders get 201 and wait. Nothing else would show it. */
    @Bean
    HealthIndicator orderConsumersHealthIndicator(ConsumerRestarter consumers) {
        return () -> (consumers.areAway() ? Health.down() : Health.up()).build();
    }
}
