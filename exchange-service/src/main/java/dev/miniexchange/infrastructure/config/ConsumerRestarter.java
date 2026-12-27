package dev.miniexchange.infrastructure.config;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.KafkaException;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.event.ConcurrentContainerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent.Reason;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.TaskScheduler;

/**
 * Starts the consumers again after Kafka has shut one out (section 5.5, trap T21). Spring Kafka tells of a stop on the
 * thread of a consumer, partly under the lock of the listener. So the methods for these events never wait.
 */
@Slf4j
@RequiredArgsConstructor
class ConsumerRestarter {

    private static final Duration WAIT = Duration.ofSeconds(1);

    private final KafkaListenerEndpointRegistry listeners;
    private final TaskScheduler scheduler;

    /** Why consumers have ended by themselves. The event of the whole listener knows only the first one that ended. */
    private final Set<Reason> reasons = ConcurrentHashMap.newKeySet();

    /** A planned start counts only until the next stop. */
    private final AtomicInteger stops = new AtomicInteger();

    private boolean serviceCloses;

    @EventListener
    void rememberReason(ConsumerStoppedEvent stopped) {
        if (stopped.getReason() != Reason.NORMAL) {
            reasons.add(stopped.getReason());
        }
    }

    /** Comes when the last consumer has ended. */
    @EventListener
    void planNextStart(ConcurrentContainerStoppedEvent stopped) {
        int stop = stops.incrementAndGet();
        if (listener().isInExpectedState()) {
            // Somebody asked for this stop. A consumer that is shut out at the same time changes nothing.
            reasons.clear();
        } else if (reasons.equals(Set.of(Reason.FENCED))) {
            log.warn("Kafka has shut out a consumer, and all consumers have stopped. They start again in one second");
            planStart(stop);
        } else {
            log.error("The consumers have stopped and stay stopped: {}. Start the service again", reasons);
        }
    }

    private void planStart(int stop) {
        try {
            scheduler.schedule(() -> startAgain(stop), scheduler.getClock().instant().plus(WAIT));
        } catch (TaskRejectedException e) {
            log.info("The consumers do not start again, because the service closes");
        }
    }

    /** Never runs at the same time as the method below. */
    private synchronized void startAgain(int stop) {
        if (serviceCloses || stops.get() != stop) {
            return;
        }
        try {
            listener().start();
        } catch (KafkaException e) {
            log.warn("The consumers could not start: {}", NestedExceptionUtils.getMostSpecificCause(e).toString());
            // Some of the four may run already. After their end, the next start is planned as before.
            listener().stopAbnormally(() -> { });
        }
    }

    /** Comes before Spring stops the listener. So a start that has begun is stopped too, and no other one follows. */
    @EventListener(ContextClosedEvent.class)
    synchronized void endWithTheService() {
        serviceCloses = true;
    }

    /** The service has one listener, the one of OrderCommandConsumer. */
    private MessageListenerContainer listener() {
        return listeners.getListenerContainers().iterator().next();
    }
}
