package dev.miniexchange.infrastructure.config;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.event.ConcurrentContainerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent.Reason;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.TaskScheduler;

/**
 * Starts the consumers again after Kafka has shut one out (trap T21). Spring Kafka tells of each stop on the thread of
 * a consumer, and the last time under the lock of the listener. So nothing here waits.
 */
@Slf4j
@RequiredArgsConstructor
class ConsumerRestarter {

    private static final Duration WAIT = Duration.ofSeconds(1);

    private final KafkaListenerEndpointRegistry listeners;
    private final TaskScheduler scheduler;

    /** Why the consumers have ended. The event of the whole listener knows only the reason of the first one. */
    private final Set<Reason> reasons = ConcurrentHashMap.newKeySet();

    @EventListener
    void rememberReason(ConsumerStoppedEvent stopped) {
        reasons.add(stopped.getReason());
    }

    /** Comes when the last consumer has ended. */
    @EventListener
    void planNextStart(ConcurrentContainerStoppedEvent stopped) {
        if (reasons.contains(Reason.FENCED)) {
            log.warn("Kafka has shut out a consumer, and all consumers have stopped. They start again in {} ms",
                    WAIT.toMillis());
            scheduler.schedule(this::startAgain, scheduler.getClock().instant().plus(WAIT));
        }
    }

    private void startAgain() {
        reasons.clear();
        listener().start();
    }

    /** The service has one listener, the one of OrderCommandConsumer. */
    private MessageListenerContainer listener() {
        return listeners.getListenerContainers().iterator().next();
    }
}
