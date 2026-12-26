package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaAdmin;

/** The topic of section 5.3 in the real Kafka. */
class KafkaConfigIT extends IntegrationTest {

    @Autowired
    private KafkaAdmin kafka;

    @Test
    void should_create_topic_with_four_partitions_and_one_replica_when_service_starts() {
        assertThat(kafka.describeTopics("order-command").get("order-command").partitions())
                .extracting(partition -> partition.partition(), partition -> partition.replicas().size())
                .containsExactly(tuple(0, 1), tuple(1, 1), tuple(2, 1), tuple(3, 1));
    }
}
