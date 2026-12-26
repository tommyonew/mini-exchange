package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.MessageListenerContainer;

/** The topic of section 5.3 in the real Kafka, and the settings of section 5.4 for the listener. */
class KafkaConfigIT extends IntegrationTest {

    @Autowired
    private KafkaAdmin kafka;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private ConsumerFactory<String, String> consumers;

    @Test
    void should_create_topic_with_four_partitions_and_one_replica_when_service_starts() {
        assertThat(kafka.describeTopics("order-command").get("order-command").partitions())
                .extracting(partition -> partition.partition(), partition -> partition.replicas().size())
                .containsExactly(tuple(0, 1), tuple(1, 1), tuple(2, 1), tuple(3, 1));
    }

    /** With another setting, Kafka could take a batch for done before the consumer says so, or skip old messages. */
    @Test
    void should_leave_every_acknowledgment_to_the_consumer_when_it_listens() {
        assertThat(listeners.getListenerContainers()).singleElement()
                .extracting(MessageListenerContainer::getContainerProperties).satisfies(listener -> {
                    assertThat(listener.getAckMode()).isEqualTo(AckMode.MANUAL);
                    assertThat(listener.getMessageListener()).isInstanceOf(BatchMessageListener.class);
                });
        assertThat(consumers.getConfigurationProperties())
                .containsEntry("enable.auto.commit", false).containsEntry("auto.offset.reset", "earliest");
    }
}
