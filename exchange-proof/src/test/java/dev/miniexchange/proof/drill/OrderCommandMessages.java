package dev.miniexchange.proof.drill;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** The messages that are in Kafka now, and the place where the engine goes on. */
final class OrderCommandMessages {

    private static final String TOPIC = "order-command";

    /** With the group of the engine, a reader can ask what the engine has acknowledged. It does not join the group. */
    private static final Map<String, Object> KAFKA = Map.of("bootstrap.servers", "127.0.0.1:19092",
            "group.id", "exchange-engine", "enable.auto.commit", false);

    private OrderCommandMessages() {
    }

    /** For each command, for example PLACE:950, the offsets of all its messages. */
    static List<List<Long>> findOffsets(List<String> commands) {
        List<ConsumerRecord<String, String>> messages = new ArrayList<>();
        try (KafkaConsumer<String, String> reader = openReader()) {
            List<TopicPartition> all =
                    IntStream.range(0, 4).mapToObj(number -> new TopicPartition(TOPIC, number)).toList();
            reader.assign(all);
            reader.seekToBeginning(all);
            Map<TopicPartition, Long> ends = reader.endOffsets(all);
            while (all.stream().anyMatch(each -> reader.position(each) < ends.get(each))) {
                reader.poll(Duration.ofMillis(100)).forEach(messages::add);
            }
        }
        return commands.stream().map(command -> messages.stream()
                .filter(message -> message.value().contains('"' + command + '"'))
                .map(ConsumerRecord::offset).toList()).toList();
    }

    static Set<String> findTopics() {
        try (KafkaConsumer<String, String> reader = openReader()) {
            return reader.listTopics().keySet();
        }
    }

    /** The place after what the engine has acknowledged. It is never among the messages of older rounds. */
    static long findNextOffset(int partition) {
        TopicPartition place = new TopicPartition(TOPIC, partition);
        try (KafkaConsumer<String, String> reader = openReader()) {
            long first = reader.beginningOffsets(Set.of(place)).get(place);
            return Optional.ofNullable(reader.committed(Set.of(place)).get(place)).map(OffsetAndMetadata::offset)
                    .filter(next -> next > first).orElse(first);
        }
    }

    private static KafkaConsumer<String, String> openReader() {
        return new KafkaConsumer<>(KAFKA, new StringDeserializer(), new StringDeserializer());
    }
}
