package dev.miniexchange.infrastructure.config;

import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.event.EventListener;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.event.ConcurrentContainerStoppedEvent;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Lets each consumer come to its end when Kafka has shut it out or the listener stops, and leaves nothing of it behind
 * (section 5.5). Spring Boot finds this bean and lets it change the consumers and the listener before they run.
 */
@Slf4j
@RequiredArgsConstructor
class ConsumerEndGuard implements DefaultKafkaConsumerFactoryCustomizer,
        ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> {

    /**
     * Only a refused commit has been seen. The other two are a precaution that no run has needed: the Kafka client can
     * throw a KafkaException there too, for example when a listener of the rebalance fails.
     */
    private static final Set<String> LAST_STEPS = Set.of("commitSync", "unsubscribe", "close");
    private static final String HEARTBEAT_THREAD = "kafka-coordinator-heartbeat-thread";

    private final KafkaListenerEndpointRegistry listeners;

    /** Has the threads of the consumers, and every thread that they start. Another service has its own group. */
    private final ThreadGroup threads = new ThreadGroup("order-consumers");

    @Override
    @SuppressWarnings("unchecked")
    public void customize(DefaultKafkaConsumerFactory<?, ?> factory) {
        ((DefaultKafkaConsumerFactory<Object, Object>) factory).addPostProcessor(this::guard);
    }

    @SuppressWarnings("unchecked")
    private Consumer<Object, Object> guard(Consumer<Object, Object> consumer) {
        ProxyFactory guarded = new ProxyFactory(consumer);
        guarded.addAdvice(new Guard());
        return (Consumer<Object, Object>) guarded.getProxy();
    }

    @Override
    public void configure(ConcurrentMessageListenerContainer<Object, Object> listener) {
        SimpleAsyncTaskExecutor starter = new SimpleAsyncTaskExecutor("order-consumer-");
        starter.setThreadGroup(threads);
        listener.getContainerProperties().setListenerTaskExecutor(starter);
    }

    private boolean isListening() {
        return listeners.getListenerContainers().stream().anyMatch(MessageListenerContainer::isRunning);
    }

    /**
     * Comes when all consumers have closed. When Kafka has refused a heartbeat, the Kafka client forgets the thread
     * that sent it. This thread then waits for ever and holds the memory of its consumer. Only an interrupt ends it.
     */
    @EventListener(ConcurrentContainerStoppedEvent.class)
    void endForgottenThreads() {
        Thread[] left = new Thread[2 * threads.activeCount()];
        threads.enumerate(left);
        Stream.of(left).filter(Objects::nonNull).filter(thread -> thread.getName().startsWith(HEARTBEAT_THREAD))
                .forEach(Thread::interrupt);
    }

    /** Stands between Spring Kafka and the Kafka client of one consumer, on the thread of this consumer. */
    private class Guard implements MethodInterceptor {

        private FencedInstanceIdException shutOut;

        /**
         * A consumer that was shut out must not poll again. Between two attempts of a batch, Spring Kafka logs that
         * error and goes on. The Kafka client then joins again with a second heartbeat thread, and its close() wakes
         * only one of the two. If that is the wrong one, the consumer never ends.
         */
        @Override
        public Object invoke(MethodInvocation call) throws Throwable {
            String step = call.getMethod().getName();
            if (shutOut != null && step.equals("poll")) {
                throw shutOut;
            }
            try {
                return call.proceed();
            } catch (FencedInstanceIdException e) {
                shutOut = e;
                return goOnOnlyAtTheEnd(step, e);
            } catch (KafkaException e) {
                return goOnOnlyAtTheEnd(step, e);
            }
        }

        /**
         * At its end, a consumer gives back the offset of its last batch and closes. When Kafka refuses that, Spring
         * Kafka would break off: the consumer stays open, and the listener never tells that all have stopped.
         */
        private Object goOnOnlyAtTheEnd(String step, KafkaException refusal) {
            if (!LAST_STEPS.contains(step) || isListening()) {
                throw refusal;
            }
            // Nothing is lost. A batch without its offset comes again, and the engine skips it as a duplicate.
            log.warn("A consumer ends although Kafka refused its {}: {}", step, refusal.toString());
            return null;
        }
    }
}
