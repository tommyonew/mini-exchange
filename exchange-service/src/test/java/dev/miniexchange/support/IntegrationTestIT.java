package dev.miniexchange.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

/** What the other integration tests may expect from their base class. */
class IntegrationTestIT extends IntegrationTest {

    @Autowired
    private Flyway flyway;

    @Autowired
    private TestRestTemplate http;

    @Autowired
    private Environment settings;

    @Autowired
    private Clock clockOfTheService;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Test
    void should_start_the_service_when_database_is_empty() {
        assertThat(flyway.info().applied())
                .extracting(migration -> migration.getScript())
                .containsExactly("V1__init.sql", "V2__seed.sql");
        assertThat(http.getForObject("/actuator/health", String.class)).contains("\"status\":\"UP\"");
    }

    @Test
    void should_keep_every_commit_and_allow_many_connections_when_postgres_runs() {
        assertThat(jdbc.queryForObject("SHOW fsync", String.class)).isEqualTo("on");
        assertThat(jdbc.queryForObject("SHOW synchronous_commit", String.class)).isEqualTo("on");
        assertThat(jdbc.queryForObject("SHOW max_connections", String.class)).isEqualTo("300");
    }

    @Test
    void should_not_create_a_topic_when_nobody_asked_for_it() throws Exception {
        assertThatThrownBy(() -> kafka.partitionsFor("unknown-topic")).isInstanceOf(TimeoutException.class);

        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            assertThat(admin.listTopics().names().get()).doesNotContain("unknown-topic");
        }
    }

    @Test
    void should_run_nothing_by_itself_when_no_test_starts_it() {
        assertThat(List.of("exchange.relay.tick", "exchange.sweeper.tick", "exchange.backlog.tick"))
                .extracting(tick -> settings.getProperty(tick, Duration.class))
                .containsOnly(Duration.ofDays(1));
        assertThat(settings.getProperty("spring.kafka.listener.auto-startup")).isEqualTo("false");
    }

    @Test
    void should_give_the_service_the_time_in_microseconds_when_a_test_sets_the_clock() {
        clock.set(Instant.parse("2027-01-02T03:04:05.123456789Z"));

        assertThat(clockOfTheService.instant()).isEqualTo(Instant.parse("2027-01-02T03:04:05.123456Z"));
    }

    @Test
    void should_set_the_clock_back_when_a_test_begins() {
        clock.set(Instant.parse("2027-01-02T03:04:05Z"));
        assertThat(clock.instant()).isEqualTo(Instant.parse("2027-01-02T03:04:05Z"));

        reset();

        assertThat(clock.instant()).isEqualTo(Instant.parse("2026-12-25T03:00:00.123456Z"));
    }

    @Test
    void should_empty_the_tables_when_a_test_begins() {
        fillEveryTable();
        assertThat(rowsOfEachTable()).doesNotContainValue(0L);

        reset();

        assertThat(rowsOfEachTable()).containsOnly(
                entry("engine_partition", 4L), entry("instrument", 8L), entry("account", 1L),
                entry("deposit", 0L), entry("orders", 0L), entry("outbox", 0L), entry("processed_event", 0L),
                entry("trade", 0L), entry("ledger_txn", 0L), entry("ledger_entry", 0L), entry("balance", 0L));
        assertThat(jdbc.queryForObject("SELECT id FROM account", Long.class)).isZero();
        assertThat(jdbc.queryForList("SELECT epoch + last_seq FROM engine_partition", Long.class)).containsOnly(0L);
    }

    /** The second reset finds an empty topic. */
    @Test
    void should_empty_the_topic_when_a_test_begins() throws Exception {
        for (int partition : List.of(0, 1, 1, 2, 3)) {
            kafka.send("order-command", partition, "ALFA", "{}").get(5, TimeUnit.SECONDS);
        }
        assertThat(messagesOfEachPartition()).containsExactly(1L, 2L, 1L, 1L);

        reset();
        assertThat(messagesOfEachPartition()).containsExactly(0L, 0L, 0L, 0L);

        reset();
        assertThat(messagesOfEachPartition()).containsExactly(0L, 0L, 0L, 0L);
    }

    @Test
    void should_never_give_an_order_id_twice_when_tables_were_emptied() {
        long idBefore = placeOrder();

        reset();

        assertThat(placeOrder()).isGreaterThan(idBefore);
    }

    private List<Long> messagesOfEachPartition() throws Exception {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            List<Long> first = offsets(admin, OffsetSpec.earliest());
            List<Long> next = offsets(admin, OffsetSpec.latest());
            return IntStream.range(0, 4).mapToObj(partition -> next.get(partition) - first.get(partition)).toList();
        }
    }

    private static List<Long> offsets(AdminClient admin, OffsetSpec which) throws Exception {
        Map<TopicPartition, ListOffsetsResultInfo> offsets = admin.listOffsets(IntStream.range(0, 4).boxed()
                .collect(Collectors.toMap(partition -> new TopicPartition("order-command", partition),
                        partition -> which))).all().get();
        return IntStream.range(0, 4)
                .mapToObj(partition -> offsets.get(new TopicPartition("order-command", partition)).offset()).toList();
    }

    private long placeOrder() {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (9, now()) ON CONFLICT DO NOTHING");
        return jdbc.queryForObject("""
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                VALUES (9, 'a', 'ALFA', 'BUY', 10, 5, now()) RETURNING id
                """, Long.class);
    }

    private Map<String, Long> rowsOfEachTable() {
        return jdbc.queryForList("""
                SELECT tablename FROM pg_tables
                WHERE schemaname = 'public' AND tablename <> 'flyway_schema_history'
                """, String.class).stream()
                .collect(Collectors.toMap(Function.identity(),
                        table -> jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class)));
    }

    private void fillEveryTable() {
        jdbc.execute("""
                UPDATE engine_partition SET epoch = 5, last_seq = 9;
                INSERT INTO account (id, created_at) VALUES (7, now()), (8, now());
                INSERT INTO deposit (deposit_id, account_id, asset, amount, created_at)
                VALUES ('a', 7, 'IDR', 100, now());
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                VALUES (7, 'a', 'ALFA', 'BUY', 10, 5, now()), (8, 'a', 'ALFA', 'SELL', 10, 5, now());
                INSERT INTO outbox (event_id, order_id, partition_id, message_key, payload, created_at)
                SELECT 'PLACE:' || id, id, 0, symbol, '{}', now() FROM orders;
                INSERT INTO processed_event (event_id, partition_id, seq, processed_at) VALUES ('PLACE:1', 0, 1, now());
                INSERT INTO trade (partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity,
                                   executed_at)
                SELECT 0, 1, 1, 'ALFA', min(id), max(id), 10, 5, now() FROM orders;
                INSERT INTO ledger_txn (ref, kind, created_at) VALUES ('DEPOSIT:a', 'DEPOSIT', now());
                INSERT INTO ledger_entry (txn_ref, line_no, account_id, asset, bucket, amount)
                VALUES ('DEPOSIT:a', 1, 0, 'IDR', 'AVAILABLE', -100), ('DEPOSIT:a', 2, 7, 'IDR', 'AVAILABLE', 100);
                INSERT INTO balance (account_id, asset, available) VALUES (0, 'IDR', -100), (7, 'IDR', 100);
                """);
    }
}
