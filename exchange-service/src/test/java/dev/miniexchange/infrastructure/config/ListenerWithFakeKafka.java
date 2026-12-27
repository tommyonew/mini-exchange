package dev.miniexchange.infrastructure.config;

import static org.awaitility.Awaitility.await;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * The listener of the tests for section 5.5, "When Kafka shuts out a consumer". It is the real one of Spring Kafka
 * with the settings of the service. Only Kafka is replaced, and a planned start waits until the test runs it.
 */
@ExtendWith(OutputCaptureExtension.class)
@Timeout(120)
abstract class ListenerWithFakeKafka {

    static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    ConfigurableApplicationContext service;
    MessageListenerContainer listener;
    FakeKafka kafka;
    PlannedStarts planned;

    @BeforeEach
    void startTheService() {
        service = new SpringApplicationBuilder(ServiceWithFakeKafka.class).web(WebApplicationType.NONE)
                .profiles("test").run("--spring.kafka.admin.auto-create=false");
        kafka = service.getBean(FakeKafka.class);
        planned = service.getBean(PlannedStarts.class);
        listener = service.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().iterator().next();
    }

    /** The second line is for a test that fails because the listener runs after the end of the service. */
    @AfterEach
    void closeTheService() {
        service.close();
        listener.stop();
    }

    void startListener() {
        listener.start();
        kafka.lastFour();
    }

    void shutOut(FakeConsumer consumer) {
        consumer.isShutOut();
        awaitTheEndOfAllFour();
    }

    /** Then nothing more happens by itself. */
    void awaitTheEndOfAllFour() {
        kafka.lastFour().forEach(FakeConsumer::awaitEnd);
        await().atMost(HANG_LIMIT).until(() -> !listener.isRunning());
    }

    Status health() {
        return service.getBean("orderConsumersHealthIndicator", HealthIndicator.class).health().getStatus();
    }

    /** Without a stereotype, so that no other test finds it (see ExchangeApplication). */
    @ImportAutoConfiguration(KafkaAutoConfiguration.class)
    @Import(KafkaConfig.class)
    static class ServiceWithFakeKafka {

        /** Spring Boot customizes its own factory in the same way. */
        @Bean
        FakeKafka fakeKafka(ObjectProvider<DefaultKafkaConsumerFactoryCustomizer> customizers) {
            FakeKafka kafka = new FakeKafka();
            customizers.orderedStream().forEach(customizer -> customizer.customize(kafka));
            return kafka;
        }

        @Bean
        PlannedStarts plannedStarts() {
            return new PlannedStarts();
        }

        @KafkaListener(topics = "order-command")
        void read(List<String> batch) {
        }
    }

    /** Keeps each task until the test runs it. */
    static class PlannedStarts extends ThreadPoolTaskScheduler {

        final List<Duration> waits = new CopyOnWriteArrayList<>();
        private final List<Runnable> starts = new CopyOnWriteArrayList<>();

        PlannedStarts() {
            setClock(Clock.fixed(Instant.parse("2026-12-25T03:00:00Z"), ZoneOffset.UTC));
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable start, Instant time) {
            starts.add(start);
            waits.add(Duration.between(getClock().instant(), time));
            return super.schedule(() -> { }, time);
        }

        /** An error ends only this task, as in the real scheduler, which also logs it. */
        Future<?> runLast() {
            FutureTask<?> start = new FutureTask<>(starts.get(starts.size() - 1), null);
            start.run();
            return start;
        }
    }
}
