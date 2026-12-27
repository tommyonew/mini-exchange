package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * Section 5.5, "When Kafka shuts out a consumer". The listener is the real one of Spring Kafka with the settings of
 * the service. Only Kafka is replaced, and a planned start waits until the test runs it.
 */
@Timeout(120)
class ConsumerRestarterTest {

    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    private ConfigurableApplicationContext service;
    private MessageListenerContainer listener;
    private FakeKafka kafka;
    private PlannedStarts planned;

    @BeforeEach
    void startTheListener() {
        service = new SpringApplicationBuilder(ServiceWithFakeKafka.class).web(WebApplicationType.NONE)
                .profiles("test").run("--spring.kafka.admin.auto-create=false");
        kafka = service.getBean(FakeKafka.class);
        planned = service.getBean(PlannedStarts.class);
        listener = service.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().iterator().next();
        listener.start();
    }

    @AfterEach
    void closeTheService() {
        service.close();
    }

    @Nested
    class StartAgain {

        @Test
        void should_start_all_four_after_one_second_when_kafka_shuts_out_one() {
            shutOut(kafka.lastFour().get(1));

            assertThat(planned.waits).containsExactly(Duration.ofSeconds(1));
            assertThat(listener.isRunning()).isFalse();

            planned.runLast();

            assertThat(listener.isRunning()).isTrue();
            assertThat(kafka.madeConsumers()).isEqualTo(8);
        }

        /** The event of the whole listener has the reason of the consumer that ended first. Here it is NORMAL. */
        @Test
        void should_start_again_when_the_other_three_have_ended_first() {
            List<FakeConsumer> four = kafka.lastFour();
            four.get(1).endsAfter(List.of(four.get(0), four.get(2), four.get(3)));

            shutOut(four.get(1));

            assertThat(planned.waits).hasSize(1);
        }

        @Test
        void should_plan_one_start_when_kafka_shuts_out_two_together() {
            List<FakeConsumer> four = kafka.lastFour();
            four.get(0).endsAfter(List.of(four.get(2), four.get(3)));
            four.get(2).isShutOut();

            shutOut(four.get(0));

            assertThat(planned.waits).hasSize(1);
        }

        @Test
        void should_start_again_each_time_when_kafka_shuts_out_a_consumer_ten_times() {
            for (int time = 1; time <= 10; time++) {
                shutOut(kafka.lastFour().get(time % 4));
                assertThat(planned.waits).as("time %s", time).hasSize(time);
                planned.runLast();
                assertThat(listener.isRunning()).as("time %s", time).isTrue();
            }
        }
    }

    /** Returns when the threads of all four have ended. Then nothing more happens by itself. */
    private void shutOut(FakeConsumer consumer) {
        consumer.isShutOut();
        kafka.lastFour().forEach(FakeConsumer::awaitEnd);
        await().atMost(HANG_LIMIT).until(() -> !listener.isRunning());
    }

    /** Without a stereotype, so that no other test finds it (see ExchangeApplication). */
    @ImportAutoConfiguration(KafkaAutoConfiguration.class)
    @Import(KafkaConfig.class)
    static class ServiceWithFakeKafka {

        @Bean
        FakeKafka fakeKafka() {
            return new FakeKafka();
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

        private final List<Duration> waits = new CopyOnWriteArrayList<>();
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

        void runLast() {
            starts.get(starts.size() - 1).run();
        }
    }
}
