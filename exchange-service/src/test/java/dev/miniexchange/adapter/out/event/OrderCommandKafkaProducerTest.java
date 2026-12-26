package dev.miniexchange.adapter.out.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.out.OutboxRow;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

/** What the producer does when Kafka takes a message and then says nothing. */
@Timeout(10)
class OrderCommandKafkaProducerTest {

    private static final List<OutboxRow> ROWS =
            List.of(new OutboxRow(1, 0, "ALFA", "{}"), new OutboxRow(2, 1, "GAMA", "{}"));

    /** The producer of the Kafka library for tests. It takes every message and confirms none by itself. */
    private final MockProducer<String, String> silentKafka =
            new MockProducer<>(false, new StringSerializer(), new StringSerializer());

    private final OrderCommandKafkaProducer producer = new OrderCommandKafkaProducer(
            new KafkaTemplate<>(new MockProducerFactory<>(() -> silentKafka)),
            new NewTopic("order-command", 4, (short) 1), Duration.ofMillis(30), Duration.ofMillis(50));

    @AfterEach
    void clearInterrupt() {
        Thread.interrupted();
    }

    /** The real client can stay silent for ever, because it lets no message expire before it has a producer id. */
    @Test
    void should_fail_when_kafka_says_nothing_until_the_limit() {
        assertThatThrownBy(() -> producer.publish(ROWS))
                .isInstanceOf(KafkaException.class).hasMessageContaining("did not confirm");

        assertThat(silentKafka.history()).hasSize(2);
    }

    @Test
    void should_stay_interrupted_when_the_service_stops_during_the_wait() {
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> producer.publish(ROWS))
                .isInstanceOf(KafkaException.class).hasCauseInstanceOf(InterruptedException.class);

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
    }
}
