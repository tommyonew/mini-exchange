package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.boot.actuate.health.Status.DOWN;
import static org.springframework.boot.actuate.health.Status.UP;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.IntStream;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.system.CapturedOutput;

/** Section 5.5: the health check says DOWN from the stop until all four consumers are back in the consumer group. */
class OrderConsumersHealthTest extends ListenerWithFakeKafka {

    @Test
    void should_say_up_when_the_consumers_were_never_started() {
        assertThat(health()).isEqualTo(UP);
    }

    /** Nobody has joined yet. But nothing was wrong before, so this is as without the rule. */
    @Test
    void should_say_up_when_the_consumers_start_for_the_first_time() {
        startListener();

        assertThat(health()).isEqualTo(UP);
    }

    @Test
    void should_say_down_until_all_four_are_back_when_kafka_has_shut_out_one() {
        startListener();
        shutOut(kafka.lastFour().get(1));
        assertThat(health()).as("before the start").isEqualTo(DOWN);

        planned.runLast();
        assertThat(health()).as("after the start").isEqualTo(DOWN);

        join(0, 1, 2);
        assertThat(health()).as("three are back").isEqualTo(DOWN);

        join(3);
        assertThat(health()).as("all four are back").isEqualTo(UP);
    }

    /** With a second service there are eight consumers for four partitions. */
    @Test
    void should_say_up_when_one_of_the_four_is_back_without_a_partition() {
        startListener();
        shutOut(kafka.lastFour().get(1));
        planned.runLast();
        join(0, 1, 2);

        kafka.lastFour().get(3).joins();

        assertThat(health()).isEqualTo(UP);
    }

    @Test
    void should_say_down_when_one_consumer_has_joined_twice_and_one_not_at_all() {
        startListener();
        shutOut(kafka.lastFour().get(1));
        planned.runLast();

        join(0, 1, 2, 0);

        assertThat(health()).isEqualTo(DOWN);
    }

    /** One consumer still works on its batch, so the listener cannot start again yet. */
    @Test
    void should_say_down_when_the_other_consumers_have_not_ended_yet() {
        startListener();
        CountDownLatch endOfTheBatch = new CountDownLatch(1);
        kafka.lastFour().get(3).works(endOfTheBatch);
        kafka.lastFour().get(1).isShutOut();
        kafka.lastFour().get(1).awaitEnd();

        assertThat(health()).isEqualTo(DOWN);
        assertThat(planned.waits).isEmpty();

        endOfTheBatch.countDown();
    }

    /** The fourth consumer hears the answer to its join when the listener already stops for the second time. */
    @Test
    void should_stay_down_and_log_it_once_when_kafka_shuts_out_one_before_all_are_back(CapturedOutput output) {
        startListener();
        shutOut(kafka.lastFour().get(1));
        planned.runLast();
        join(0, 1, 2);
        List<FakeConsumer> four = kafka.lastFour();
        four.get(3).joinsAfter(() -> await().atMost(HANG_LIMIT).until(() -> !listener.isRunning()));
        shutOut(four.get(1));
        assertThat(health()).isEqualTo(DOWN);

        planned.runLast();
        assertThat(health()).isEqualTo(DOWN);
        join(0, 1, 2, 3);
        assertThat(health()).isEqualTo(UP);

        assertThat(output).containsOnlyOnce("Kafka has shut out a consumer").containsOnlyOnce("consumers are back");
    }

    /** The first three were back, but they have ended again. */
    @Test
    void should_say_down_when_only_one_has_joined_since_the_last_stop() {
        startListener();
        shutOut(kafka.lastFour().get(1));
        planned.runLast();
        join(0, 1, 2);
        shutOut(kafka.lastFour().get(1));
        planned.runLast();

        join(3);

        assertThat(health()).isEqualTo(DOWN);
    }

    @Test
    void should_say_down_when_a_consumer_has_an_error_of_the_jvm() {
        startListener();

        kafka.lastFour().get(1).hasAnErrorOfTheJvm();

        awaitTheEndOfAllFour();
        assertThat(health()).isEqualTo(DOWN);
    }

    @Test
    void should_say_up_when_somebody_asked_for_the_stop() {
        startListener();

        listener.stop();

        assertThat(health()).isEqualTo(UP);
    }

    /** The integration tests end like this. The next one finds the listener as if it had never started. */
    @Test
    void should_say_up_when_somebody_stops_the_listener_on_its_way_back() {
        startListener();
        shutOut(kafka.lastFour().get(1));
        listener.start();

        listener.stop();

        assertThat(health()).isEqualTo(UP);
    }

    /** Each consumer gets the partition with its own number. */
    private void join(int... numbers) {
        IntStream.of(numbers).forEach(number ->
                kafka.lastFour().get(number).joins(new TopicPartition("order-command", number)));
    }

    private Status health() {
        return service.getBean("orderConsumersHealthIndicator", HealthIndicator.class).health().getStatus();
    }
}
