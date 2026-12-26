package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.transaction.support.TransactionTemplate;

/** The relay of section 4.6 between the real PostgreSQL and the real Kafka. */
@Timeout(60)
class RelayOutboxIT extends IntegrationTest {

    private static final String TOPIC = "order-command";

    @Autowired
    private RelayOutboxUseCase relay;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private TransactionTemplate transaction;

    @Autowired
    private ConsumerFactory<String, String> consumers;

    @Autowired
    private KafkaAdmin kafka;

    @BeforeEach
    void openAccounts() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.deposit(8, "IDR", 1_000_000);
    }

    /** ALFA and BETA share partition 0. After its change, the table holds the first row behind the other two. */
    @Test
    void should_send_in_id_order_and_mark_as_sent() {
        long first = place(7, "a-1", "ALFA");
        long second = place(7, "a-2", "BETA");
        long third = place(7, "a-3", "ALFA");
        jdbc.update("UPDATE outbox SET created_at = created_at WHERE order_id = ?", first);
        clock.set(Instant.parse("2026-12-25T04:00:00.000001Z"));

        assertThat(relay.execute()).isEqualTo(3);

        assertThat(messages()).extracting(ConsumerRecord::key, ConsumerRecord::value).containsExactly(
                tuple("ALFA", payload(first)), tuple("BETA", payload(second)), tuple("ALFA", payload(third)));
        assertThat(jdbc.queryForList("SELECT published_at AT TIME ZONE 'UTC' || '' FROM outbox", String.class))
                .containsExactly("2026-12-25 04:00:00.000001", "2026-12-25 04:00:00.000001",
                        "2026-12-25 04:00:00.000001");
        assertThat(relay.execute()).isZero();
        assertThat(messages()).hasSize(3);
    }

    @Test
    void should_send_to_the_partition_of_the_symbol() {
        Stream.of("ALFA", "BETA", "GAMA", "DELT", "EPSI", "ZETA", "IOTA", "KAPA")
                .forEach(symbol -> place(7, "order-" + symbol, symbol));

        assertThat(relay.execute()).isEqualTo(8);

        assertThat(messages()).extracting(ConsumerRecord::partition, ConsumerRecord::key).containsExactly(
                tuple(0, "ALFA"), tuple(0, "BETA"), tuple(1, "GAMA"), tuple(1, "DELT"),
                tuple(2, "EPSI"), tuple(2, "ZETA"), tuple(3, "IOTA"), tuple(3, "KAPA"));
    }

    @Test
    void should_leave_the_rest_for_the_next_run_when_batch_is_full() {
        List<String> payloads = fillOutbox(501);

        assertThat(relay.execute()).isEqualTo(500);
        assertThat(messages()).extracting(ConsumerRecord::value).isEqualTo(payloads.subList(0, 500));

        assertThat(relay.execute()).isEqualTo(1);
        assertThat(messages()).extracting(ConsumerRecord::value).isEqualTo(payloads);
    }

    /** Trap T2: the ids follow the inserts and not the commits. */
    @Test
    void should_send_row_with_lower_id_when_it_commits_later() {
        long[] orders = transaction.execute(open -> {
            long lower = place(7, "a-1", "ALFA");
            long higher = inAnotherThread(() -> place(8, "b-1", "ALFA"));
            assertThat(inAnotherThread(relay::execute)).isEqualTo(1);
            assertThat(messages()).extracting(ConsumerRecord::value).containsExactly(payload(higher));
            return new long[] {lower, higher};
        });
        assertThat(jdbc.queryForList("SELECT order_id FROM outbox ORDER BY id", Long.class))
                .containsExactly(orders[0], orders[1]);

        assertThat(relay.execute()).isEqualTo(1);

        assertThat(messages()).extracting(ConsumerRecord::value)
                .containsExactly(payload(orders[1]), payload(orders[0]));
        assertThat(unsentRows()).isZero();
    }

    @Test
    void should_do_nothing_when_another_relay_holds_the_lock() {
        place(7, "a-1", "ALFA");

        transaction.executeWithoutResult(otherRelay -> {
            assertThat(jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(4201)", Boolean.class)).isTrue();

            assertThat(inAnotherThread(relay::execute)).isZero();

            assertThat(messages()).isEmpty();
            assertThat(unsentRows()).isEqualTo(1);
        });
        assertThat(relay.execute()).isEqualTo(1);
    }

    /** Kafka keeps the last number of a producer only when idempotence is on. The number keeps a retry in its place. */
    @Test
    void should_number_the_messages_when_it_sends() throws Exception {
        place(7, "a-1", "KAPA");
        relay.execute();

        TopicPartition partition = new TopicPartition(TOPIC, 3);
        try (Admin admin = Admin.create(kafka.getConfigurationProperties())) {
            assertThat(admin.describeProducers(List.of(partition)).partitionResult(partition).get().activeProducers())
                    .isNotEmpty().allSatisfy(producer -> assertThat(producer.lastSequence()).isNotNegative());
        }
    }

    private long place(long accountId, String clientOrderId, String symbol) {
        return steps.placeOrder(clientOrderId, new OrderTerms(accountId, symbol, Side.BUY, 100, 10)).order().orderId();
    }

    /** All rows go to partition 0. The payload is a number that grows with the id of the row. */
    private List<String> fillOutbox(int rows) {
        jdbc.update("""
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                SELECT 7, 'a-' || n, 'ALFA', 'BUY', 100, 10, now() FROM generate_series(1, ?) n
                """, rows);
        jdbc.update("""
                INSERT INTO outbox (event_id, order_id, partition_id, message_key, payload, created_at)
                SELECT 'PLACE:' || id, id, 0, 'ALFA', row_number() OVER (ORDER BY id), now() FROM orders ORDER BY id
                """);
        return IntStream.rangeClosed(1, rows).mapToObj(String::valueOf).toList();
    }

    private String payload(long orderId) {
        return jdbc.queryForObject("SELECT payload FROM outbox WHERE order_id = ?", String.class, orderId);
    }

    private long unsentRows() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class);
    }

    /** Another thread has its own connection, so also its own transaction. */
    private static <T> T inAnotherThread(Supplier<T> step) {
        return CompletableFuture.supplyAsync(step).orTimeout(10, TimeUnit.SECONDS).join();
    }

    /** Everything that is in the topic now, sorted by partition and then by offset. */
    private List<ConsumerRecord<String, String>> messages() {
        List<TopicPartition> partitions =
                IntStream.range(0, 4).mapToObj(partition -> new TopicPartition(TOPIC, partition)).toList();
        List<ConsumerRecord<String, String>> messages = new ArrayList<>();
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
                consumer.poll(Duration.ofMillis(100)).forEach(messages::add);
            }
        }
        messages.sort(Comparator.comparing(ConsumerRecord::partition));
        return messages;
    }
}
