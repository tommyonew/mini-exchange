package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.lang.Thread.State;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;

/** Section 5.5: only a consumer that Kafka has shut out is started again. */
class ConsumerRestarterTest extends ListenerWithFakeKafka {

    @BeforeEach
    void startTheListener() {
        startListener();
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

        /** Without help, Spring Kafka breaks off here and never says that this consumer has ended. */
        @ParameterizedTest
        @ValueSource(strings = {"unsubscribe", "close"})
        void should_start_again_when_the_kafka_client_of_another_consumer_fails_in_its_last_steps(String step) {
            List<FakeConsumer> four = kafka.lastFour();
            four.get(3).failsIn(step);

            shutOut(four.get(1));

            assertThat(planned.waits).hasSize(1);
            assertThat(four).allMatch(FakeConsumer::closed);
        }

        @Test
        void should_start_again_when_there_was_an_error_before_a_stop_that_was_asked_for() {
            kafka.lastFour().get(1).hasAnErrorOfTheJvm();
            awaitTheEndOfAllFour();
            listener.start();
            listener.stop();
            startListener();

            shutOut(kafka.lastFour().get(1));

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

    /** Else the listener would not know that an offset was refused, or that Kafka has shut out the consumer. */
    @Test
    void should_pass_on_the_error_of_the_kafka_client_when_the_listener_runs() {
        Consumer<Object, Object> consumer = kafka.createConsumer();
        kafka.lastConsumer().failsIn("unsubscribe");

        assertThatThrownBy(consumer::unsubscribe).isInstanceOf(KafkaException.class).hasMessage("planted");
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
        await().atMost(HANG_LIMIT).until(() -> {
            planned.runLast();
            return listener.isRunning();
        });
        assertThat(kafka.madeConsumers()).isEqualTo(10);
    }
}
