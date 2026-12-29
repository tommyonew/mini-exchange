package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** The messages that are in Kafka now, and the place where the engine goes on. */
final class OrderCommandMessages {

    private static final String TOPIC = "order-command";
    private static final String GROUP = "exchange-engine";
    private static final Pattern EVENT_ID = Pattern.compile("\"eventId\":\"([^\"]+)\"");
    private static final List<TopicPartition> ALL =
            IntStream.range(0, 4).mapToObj(number -> new TopicPartition(TOPIC, number)).toList();

    /** With the group of the engine, a reader can ask what the engine has acknowledged. It does not join the group. */
    private static final Map<String, Object> KAFKA = Map.of("bootstrap.servers", "127.0.0.1:19092",
            "group.id", GROUP, "enable.auto.commit", false);

    private OrderCommandMessages() {
    }

    /** For each command, for example PLACE:950, the offsets of all its messages. */
    static List<List<Long>> findOffsets(List<String> commands) {
        List<ConsumerRecord<String, String>> messages = readAll();
        return commands.stream().map(command -> messages.stream()
                .filter(message -> message.value().contains('"' + command + '"'))
                .map(ConsumerRecord::offset).toList()).toList();
    }

    /** By offset, the commands of this partition. A command can be there more than once. */
    static NavigableMap<Long, String> findCommands(int partition) {
        NavigableMap<Long, String> commands = new TreeMap<>();
        readAll().stream().filter(message -> message.partition() == partition).forEach(message ->
                EVENT_ID.matcher(message.value()).results().forEach(id -> commands.put(message.offset(), id.group(1))));
        return commands;
    }

    private static List<ConsumerRecord<String, String>> readAll() {
        List<ConsumerRecord<String, String>> messages = new ArrayList<>();
        try (KafkaConsumer<String, String> reader = openReader()) {
            reader.assign(ALL);
            reader.seekToBeginning(ALL);
            Map<TopicPartition, Long> ends = reader.endOffsets(ALL);
            while (ALL.stream().anyMatch(each -> reader.position(each) < ends.get(each))) {
                reader.poll(Duration.ofMillis(100)).forEach(messages::add);
            }
        }
        return messages;
    }

    static Set<String> findTopics() {
        try (KafkaConsumer<String, String> reader = openReader()) {
            return reader.listTopics().keySet();
        }
    }

    /** The place after what the engine has acknowledged. It is never among the messages of older rounds. */
    static long findNextOffset(int partition) {
        try (KafkaConsumer<String, String> reader = openReader()) {
            return findNextOffset(reader, new TopicPartition(TOPIC, partition));
        }
    }

    private static long findNextOffset(KafkaConsumer<String, String> reader, TopicPartition place) {
        long first = reader.beginningOffsets(Set.of(place)).get(place);
        return Optional.ofNullable(reader.committed(Set.of(place)).get(place)).map(OffsetAndMetadata::offset)
                .filter(next -> next > first).orElse(first);
    }

    /** By partition, the messages that the engine has not acknowledged. A partition without one is left out. */
    static Map<Integer, Long> countUnacknowledged() {
        Map<Integer, Long> messages = new TreeMap<>();
        try (KafkaConsumer<String, String> reader = openReader()) {
            for (TopicPartition place : ALL) {
                long next = findNextOffset(reader, place);
                messages.put(place.partition(), reader.endOffsets(Set.of(place)).get(place) - next);
            }
        }
        messages.values().removeIf(number -> number == 0);
        return messages;
    }

    /** By partition, the name of its consumer, for example exchange-1-0. In a rebalance, it waits for the end. */
    static Map<Integer, String> awaitOwners() {
        return await("an owner of each partition").atMost(Duration.ofSeconds(60))
                .until(OrderCommandMessages::findOwners, owners -> owners.size() == ALL.size());
    }

    /** A partition without an owner is left out. */
    static Map<Integer, String> findOwners() {
        Map<Integer, String> owners = new TreeMap<>();
        try (Admin kafka = Admin.create(Map.of("bootstrap.servers", "127.0.0.1:19092"))) {
            kafka.describeConsumerGroups(List.of(GROUP)).describedGroups().get(GROUP).toCompletionStage()
                    .toCompletableFuture().join().members()
                    .forEach(consumer -> consumer.assignment().topicPartitions().forEach(place ->
                            owners.put(place.partition(), consumer.groupInstanceId().orElse("without a name"))));
        }
        return owners;
    }

    private static KafkaConsumer<String, String> openReader() {
        return new KafkaConsumer<>(KAFKA, new StringDeserializer(), new StringDeserializer());
    }
}
