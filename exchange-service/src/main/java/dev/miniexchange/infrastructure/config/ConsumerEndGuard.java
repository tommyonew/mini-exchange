package dev.miniexchange.infrastructure.config;

import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerPostProcessor;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Lets each consumer come to its end when the listener stops. It then gives back the offset of its last batch and
 * closes. Kafka can refuse that, for example because it has shut out this consumer too. Without this class, Spring
 * Kafka breaks off there: the consumer stays open, and the listener never tells that all have stopped.
 */
@Slf4j
@RequiredArgsConstructor
class ConsumerEndGuard implements ConsumerPostProcessor<Object, Object>, MethodInterceptor {

    private static final Set<String> LAST_STEPS = Set.of("commitSync", "unsubscribe", "close");

    private final KafkaListenerEndpointRegistry listeners;

    @Override
    @SuppressWarnings("unchecked")
    public Consumer<Object, Object> apply(Consumer<Object, Object> consumer) {
        ProxyFactory guarded = new ProxyFactory(consumer);
        guarded.addAdvice(this);
        return (Consumer<Object, Object>) guarded.getProxy();
    }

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
}
