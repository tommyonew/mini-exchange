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
 * Lets each consumer come to its end when the listener stops, and leaves nothing of it behind (section 5.5). Spring
 * Boot finds this bean and lets it change the consumers and the listener before they run.
 */
@Slf4j
@RequiredArgsConstructor
class ConsumerEndGuard implements DefaultKafkaConsumerFactoryCustomizer, MethodInterceptor,
        ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> {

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
        guarded.addAdvice(this);
        return (Consumer<Object, Object>) guarded.getProxy();
    }

    @Override
    public void configure(ConcurrentMessageListenerContainer<Object, Object> listener) {
        SimpleAsyncTaskExecutor starter = new SimpleAsyncTaskExecutor("order-consumer-");
        starter.setThreadGroup(threads);
        listener.getContainerProperties().setListenerTaskExecutor(starter);
    }

    /**
     * At its end, a consumer gives back the offset of its last batch and closes. Kafka can refuse that, for example
     * because it has shut out this consumer too. Without this method, Spring Kafka breaks off there: the consumer stays
     * open, and the listener never tells that all have stopped.
     */
    @Override
    public Object invoke(MethodInvocation call) throws Throwable {
        try {
            return call.proceed();
        } catch (KafkaException e) {
            String step = call.getMethod().getName();
            if (!LAST_STEPS.contains(step) || isListening()) {
                throw e;
            }
            // Nothing is lost. A batch without its offset comes again, and the engine skips it as a duplicate.
            log.warn("A consumer ends although Kafka refused its {}: {}", step, e.toString());
            return null;
        }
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
}
