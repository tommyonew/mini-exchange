package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.infrastructure.config.FakeKafka.FakeConsumer;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Section 5.5: a consumer that Kafka has shut out leaves nothing behind, however often that happens. */
class ConsumerEndGuardTest extends ListenerWithFakeKafka {

    /** Without help, Spring Kafka breaks off here and never says that this consumer has ended. */
    @ParameterizedTest
    @ValueSource(strings = {"unsubscribe", "close"})
    void should_start_again_when_the_kafka_client_of_another_consumer_fails_in_its_last_steps(String step) {
        startListener();
        List<FakeConsumer> four = kafka.lastFour();
        four.get(3).failsIn(step, new KafkaException("planted"));

        shutOut(four.get(1));

        assertThat(planned.waits).hasSize(1);
        assertThat(four).allMatch(FakeConsumer::closed);
    }

    /** Else the listener would not know that an offset was refused, or that Kafka has shut out the consumer. */
    @Test
    void should_pass_on_the_error_of_the_kafka_client_when_the_listener_runs() {
        startListener();
        Consumer<Object, Object> consumer = kafka.createConsumer();
        kafka.lastConsumer().failsIn("unsubscribe", new KafkaException("planted"));

        assertThatThrownBy(consumer::unsubscribe).isInstanceOf(KafkaException.class).hasMessage("planted");
    }

    /** The Kafka client itself would join again. It then has two heartbeat threads, and its close() never returns. */
    @Test
    void should_not_poll_again_when_kafka_has_shut_out_the_consumer_at_a_commit() {
        startListener();
        Consumer<Object, Object> consumer = kafka.createConsumer();
        kafka.lastConsumer().failsIn("commitSync", new FencedInstanceIdException("planted"));
        assertThatThrownBy(consumer::commitSync).isInstanceOf(FencedInstanceIdException.class);

        assertThatThrownBy(() -> consumer.poll(Duration.ZERO)).isInstanceOf(FencedInstanceIdException.class);
    }

    /** The Kafka client forgets this thread when Kafka has refused a heartbeat. So closing the client is not enough. */
    @Test
    void should_end_the_heartbeat_thread_when_a_consumer_has_left_it_behind() {
        startListener();
        Thread heartbeat = kafka.lastFour().get(1).startsAHeartbeatThread();

        shutOut(kafka.lastFour().get(1));

        await().atMost(HANG_LIMIT).until(() -> !heartbeat.isAlive());
    }

    /** The integration tests run several services in one JVM. */
    @Test
    void should_not_end_the_heartbeat_thread_when_it_belongs_to_another_service() {
        startListener();
        Thread heartbeat = FakeKafka.startHeartbeatThread();
        try {
            shutOut(kafka.lastFour().get(1));

            await().during(Duration.ofSeconds(1)).atMost(HANG_LIMIT).until(heartbeat::isAlive);
        } finally {
            heartbeat.interrupt();
        }
    }
}
