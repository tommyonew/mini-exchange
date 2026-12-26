package dev.miniexchange.adapter.out.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

/** The producer against the real Kafka, with a topic that takes at most 500 bytes in one packet. */
@ExtendWith(OutputCaptureExtension.class)
class OrderCommandKafkaProducerIT extends IntegrationTest {

    private static final NewTopic SMALL_MESSAGES =
            TopicBuilder.name("small-messages").partitions(3).replicas(1).config("max.message.bytes", "500").build();

    @Autowired
    private KafkaAdmin admin;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    private OrderCommandKafkaProducer producer;

    @BeforeEach
    void createTopic() {
        admin.createOrModifyTopics(SMALL_MESSAGES);
        producer = new OrderCommandKafkaProducer(kafka, SMALL_MESSAGES, Duration.ofSeconds(3), Duration.ofSeconds(5));
    }

    /** The batch has three rows for three partitions. */
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void should_fail_when_kafka_refuses_one_row(int refused) {
        assertThatThrownBy(() -> producer.publish(batchWith(refused)))
                .hasRootCauseInstanceOf(RecordTooLargeException.class);
    }

    /** The timer logs the failed run once. A line for each row would be 500 lines for a full batch. */
    @Test
    void should_not_log_the_row_when_kafka_refuses_it(CapturedOutput output) {
        Throwable failure = catchThrowable(() -> producer.publish(batchWith(1)));

        assertThat(output.toString().lines().filter(line -> line.contains(" ERROR "))).isEmpty();
        assertThat(failure).isNotNull();
    }

    /** Kafka keeps the last number of a producer only when idempotence is on. The number keeps a retry in its place. */
    @Test
    void should_number_the_messages_when_it_sends() throws Exception {
        producer.publish(List.of(new OutboxRow(1, 2, "ALFA", "{}")));

        TopicPartition partition = new TopicPartition(SMALL_MESSAGES.name(), 2);
        try (Admin client = Admin.create(admin.getConfigurationProperties())) {
            assertThat(client.describeProducers(List.of(partition)).partitionResult(partition).get().activeProducers())
                    .isNotEmpty().allSatisfy(known -> assertThat(known.lastSequence()).isNotNegative());
        }
    }

    private static List<OutboxRow> batchWith(int refused) {
        return IntStream.range(0, 3)
                .mapToObj(row -> new OutboxRow(row, row, "ALFA", "x".repeat(row == refused ? 1_000 : 10))).toList();
    }
}
