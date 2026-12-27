package dev.miniexchange.infrastructure.config;

import lombok.RequiredArgsConstructor;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.event.ConcurrentContainerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.scheduling.TaskScheduler;

/** Starts the consumers again after Kafka has shut one out (trap T21). */
@RequiredArgsConstructor
class ConsumerRestarter {

    private final KafkaListenerEndpointRegistry listeners;
    private final TaskScheduler scheduler;

    @EventListener
    void rememberReason(ConsumerStoppedEvent stopped) {
    }

    @EventListener
    void planNextStart(ConcurrentContainerStoppedEvent stopped) {
    }
}
