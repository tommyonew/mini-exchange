package dev.miniexchange.support;

import dev.miniexchange.ExchangeApplication;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/** The base class of every *IT: the whole service with a real PostgreSQL and a real Kafka. */
@SpringBootTest(classes = ExchangeApplication.class, webEnvironment = WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Import(IntegrationTest.TestClock.class)
public abstract class IntegrationTest {

    /** This command replaces the one of Testcontainers, which turns fsync off (trap T19). */
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16")
            .withCommand("postgres", "-c", "max_connections=300");

    /** Without the setting, the broker makes a missing topic with one partition (trap T9). */
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.2")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    // One start for the whole run. Nothing stops the containers here: Testcontainers removes them when Java ends.
    static {
        Startables.deepStart(POSTGRES, KAFKA).join();
    }

    /** One client for the whole run, because a new one for each test would cost more than its questions. */
    private static final Admin KAFKA_ADMIN = Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));

    /** The clock of the service. It starts at the same time in every test. */
    @Autowired
    protected TestClock clock;

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    private NewTopic orderCommandTopic;

    @DynamicPropertySource
    static void useContainers(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        properties.add("spring.datasource.username", POSTGRES::getUsername);
        properties.add("spring.datasource.password", POSTGRES::getPassword);
        properties.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    /**
     * TRUNCATE also empties the append-only tables, because their triggers refuse only UPDATE and DELETE.
     * It keeps the id counters: Kafka may still hold a message with an id of an earlier test (trap T16).
     */
    @BeforeEach
    final void reset() {
        clock.set(TestClock.START);
        jdbc.execute("""
                TRUNCATE account, deposit, orders, outbox, processed_event, trade, ledger_txn, ledger_entry, balance
                CONTINUE IDENTITY
                """);
        jdbc.update("UPDATE engine_partition SET epoch = 0, last_seq = 0");
        jdbc.update("INSERT INTO account (id, created_at) VALUES (0, now())");
        deleteMessages();
    }

    /** Most tests send nothing. Then the topic is empty, and two short questions are the whole cost. */
    private void deleteMessages() {
        KafkaFuture<Map<TopicPartition, Long>> first = offsets(OffsetSpec.earliest());
        KafkaFuture<Map<TopicPartition, Long>> next = offsets(OffsetSpec.latest());
        Map<TopicPartition, RecordsToDelete> messages = new HashMap<>();
        join(next).forEach((partition, end) -> {
            if (end > join(first).get(partition)) {
                messages.put(partition, RecordsToDelete.beforeOffset(end));
            }
        });
        if (!messages.isEmpty()) {
            join(KAFKA_ADMIN.deleteRecords(messages).all());
        }
    }

    private KafkaFuture<Map<TopicPartition, Long>> offsets(OffsetSpec which) {
        List<TopicPartition> partitions = IntStream.range(0, orderCommandTopic.numPartitions())
                .mapToObj(partition -> new TopicPartition(orderCommandTopic.name(), partition)).toList();
        return KAFKA_ADMIN.listOffsets(partitions.stream().collect(Collectors.toMap(Function.identity(), p -> which)))
                .all().thenApply(offsets -> offsets.entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset())));
    }

    private static <T> T join(KafkaFuture<T> answer) {
        return answer.toCompletionStage().toCompletableFuture().join();
    }

    /** Stands still until a test sets it. It keeps microseconds, as PostgreSQL does (trap T11). */
    @Primary
    public static class TestClock extends Clock {

        private static final Instant START = Instant.parse("2026-12-25T03:00:00.123456Z");

        private volatile Instant now = START;

        public void set(Instant time) {
            now = time.truncatedTo(ChronoUnit.MICROS);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException("The service uses UTC only");
        }
    }
}
