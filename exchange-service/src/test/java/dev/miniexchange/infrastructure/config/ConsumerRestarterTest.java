package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.lang.Thread.State;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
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
@ExtendWith(OutputCaptureExtension.class)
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
        kafka.lastFour();
    }

    /** The second line is for a test that fails because the listener runs after the end of the service. */
    @AfterEach
    void closeTheService() {
        service.close();
        listener.stop();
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

    @Nested
    class StayStopped {

        @Test
        void should_plan_nothing_when_somebody_asked_for_the_stop() {
            listener.stop();

            awaitTheEndOfAllFour();
            assertThat(planned.waits).isEmpty();
        }

        @Test
        void should_plan_nothing_when_kafka_shuts_out_a_consumer_during_a_stop_that_was_asked_for() {
            kafka.lastFour().get(1).isShutOutAfter(() -> await().atMost(HANG_LIMIT).until(() -> !listener.isRunning()));

            listener.stop();

            awaitTheEndOfAllFour();
            assertThat(planned.waits).isEmpty();
        }

        /** A test that fails while the consumers are away cleans up like this. */
        @Test
        void should_not_start_when_somebody_started_and_stopped_the_listener_during_the_wait() {
            shutOut(kafka.lastFour().get(1));
            listener.start();
            listener.stop();

            planned.runLast();

            assertThat(listener.isRunning()).isFalse();
        }

        @Test
        void should_plan_nothing_when_a_consumer_has_an_error_of_the_jvm() {
            kafka.lastFour().get(1).hasAnErrorOfTheJvm();

            awaitTheEndOfAllFour();
            assertThat(listener.isRunning()).isFalse();
            assertThat(planned.waits).isEmpty();
        }

        @Test
        void should_plan_nothing_when_one_has_an_error_and_kafka_shuts_out_another() {
            List<FakeConsumer> four = kafka.lastFour();
            four.get(3).isShutOutAfter(four.get(1)::awaitEnd);
            four.get(1).hasAnErrorOfTheJvm();

            awaitTheEndOfAllFour();
            assertThat(planned.waits).isEmpty();
        }
    }

    @Nested
    class EndOfTheService {

        @Test
        void should_not_start_when_the_service_has_closed_during_the_wait() {
            shutOut(kafka.lastFour().get(1));
            service.close();

            planned.runLast();

            assertThat(listener.isRunning()).isFalse();
        }

        /** The service closes on another thread when the start has begun, but the listener does not run yet. */
        @Test
        void should_leave_no_consumer_behind_when_the_service_closes_during_the_start() throws Exception {
            shutOut(kafka.lastFour().get(1));
            Thread closing = new Thread(service::close);
            kafka.beforeNextStart(() -> {
                closing.start();
                await().atMost(HANG_LIMIT).until(() -> closing.getState() == State.BLOCKED || !closing.isAlive());
            });

            planned.runLast();
            closing.join(HANG_LIMIT.toMillis());

            assertThat(closing.isAlive()).isFalse();
            assertThat(listener.isRunning()).isFalse();
        }

        /** The scheduler closes before the consumers have ended, and refuses the next start. */
        @Test
        void should_log_no_error_when_kafka_shuts_out_a_consumer_while_the_service_closes(CapturedOutput output) {
            planned.shutdown();

            shutOut(kafka.lastFour().get(1));

            assertThat(output).contains("has been fenced").doesNotContain("Error while stopping the container");
        }
    }

    /** For example when the name of the server has no address. Two consumers run already when the third one fails. */
    @Test
    void should_try_again_after_one_second_when_the_kafka_client_cannot_be_made() {
        shutOut(kafka.lastFour().get(1));
        kafka.beforeConsumer(7, () -> {
            throw new KafkaException("planted");
        });

        planned.runLast();

        await().atMost(HANG_LIMIT).until(() -> planned.waits.size() > 1);
        assertThat(planned.waits).containsOnly(Duration.ofSeconds(1));
        assertThat(listener.isRunning()).isFalse();

        kafka.beforeConsumer(7, () -> { });
        planned.runLast();

        assertThat(listener.isRunning()).isTrue();
        assertThat(kafka.madeConsumers()).isEqualTo(10);
    }

    private void shutOut(FakeConsumer consumer) {
        consumer.isShutOut();
        awaitTheEndOfAllFour();
    }

    /** Then nothing more happens by itself. */
    private void awaitTheEndOfAllFour() {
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

        /** An error ends only this task, as in the real scheduler. */
        void runLast() {
            new FutureTask<>(starts.get(starts.size() - 1), null).run();
        }
    }
}
