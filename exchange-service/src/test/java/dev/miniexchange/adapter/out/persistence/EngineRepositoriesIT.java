package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.matching.LiveOrder;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import dev.miniexchange.support.IntegrationTest;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.IncorrectUpdateSemanticsDataAccessException;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.transaction.support.TransactionTemplate;

/** The statements of section 4.8 against the real database. */
class EngineRepositoriesIT extends IntegrationTest {

    private static final Instant FIRST_BATCH = Instant.parse("2026-12-25T09:00:00.000001Z");
    private static final Instant SECOND_BATCH = Instant.parse("2026-12-25T09:00:01.000002Z");

    /** GAMA and DELT belong to partition 1, ALFA to partition 0. */
    private final OrderTerms buy = new OrderTerms(7, "GAMA", Side.BUY, 9100, 10);
    private final OrderTerms sell = new OrderTerms(8, "DELT", Side.SELL, 250, 300);

    @Autowired
    private EnginePartitionPort partitions;

    @Autowired
    private EngineJournalPort journal;

    @Autowired
    private TransactionTemplate transaction;

    @BeforeEach
    void openAccounts() {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
    }

    @Nested
    class Partition {

        @BeforeEach
        void giveEachPartitionItsOwnNumbers() {
            jdbc.update("UPDATE engine_partition SET epoch = 5 + partition_id, last_seq = 40 + partition_id");
        }

        @Test
        void should_raise_epoch_when_claimed() {
            assertThat(partitions.claim(1)).isEqualTo(7);
            assertThat(partitions.claim(1)).isEqualTo(8);

            assertThat(rows("engine_partition", "partition_id")).extracting("epoch", "last_seq")
                    .containsExactly(tuple(5L, 40L), tuple(8L, 41L), tuple(7L, 42L), tuple(8L, 43L));
        }

        @Test
        void should_find_last_sequence_when_epoch_is_current() {
            assertThat(partitions.lock(1, 6)).hasValue(41);
        }

        /** Partition 0 has the epoch 5, so the partition counts too. */
        @Test
        void should_find_nothing_when_epoch_is_old() {
            assertThat(partitions.lock(1, 5)).isEmpty();
        }

        @Test
        void should_change_only_its_partition_when_sequence_advances() {
            partitions.advanceSequence(1, 90);

            assertThat(rows("engine_partition", "partition_id")).extracting("epoch", "last_seq")
                    .containsExactly(tuple(5L, 40L), tuple(6L, 90L), tuple(7L, 42L), tuple(8L, 43L));
        }
    }

    @Nested
    class LiveOrders {

        @Test
        void should_load_only_live_orders_of_the_partition_in_sequence_order() {
            insertOrder(buy, "ACCEPTED", 0, null);
            long last = insertOrder(buy, "OPEN", 0, 30L);
            insertOrder(buy, "FILLED", 10, 5L);
            insertOrder(buy, "CANCELLED", 3, 6L);
            long second = insertOrder(sell, "PARTIALLY_FILLED", 120, 12L);
            insertOrder(new OrderTerms(7, "ALFA", Side.BUY, 9100, 10), "OPEN", 0, 7L);
            long first = insertOrder(buy, "PARTIALLY_FILLED", 4, 9L);

            assertThat(partitions.findLiveOrders(1)).containsExactly(
                    new LiveOrder(first, buy, 4, 9),
                    new LiveOrder(second, sell, 120, 12),
                    new LiveOrder(last, buy, 0, 30));
        }

        /** The barrier lets the claim start only when the batch has the lock. */
        @RepeatedTest(50)
        void should_wait_for_running_batch_when_claiming() {
            long orderId = insertOrder(buy, "ACCEPTED", 0, null);
            CyclicBarrier batchHasTheLock = new CyclicBarrier(2);
            CompletableFuture<PartitionClaim> claim = CompletableFuture.supplyAsync(() -> {
                meet(batchHasTheLock);
                return transaction.execute(newEngine ->
                        new PartitionClaim(partitions.claim(1), partitions.findLiveOrders(1)));
            });

            transaction.executeWithoutResult(runningBatch -> {
                partitions.lock(1, 0);
                meet(batchHasTheLock);
                awaitUntilThisTransactionBlocks(claim);
                jdbc.update("UPDATE orders SET status = 'OPEN', engine_seq = 1 WHERE id = ?", orderId);
                assertThat(claim).isNotDone();
            });

            assertThat(claim).succeedsWithin(Duration.ofSeconds(5))
                    .isEqualTo(new PartitionClaim(1, List.of(new LiveOrder(orderId, buy, 0, 1))));
        }

        /** Awaitility asks in a thread of its own, so on a connection outside of this transaction. */
        private void awaitUntilThisTransactionBlocks(CompletableFuture<?> claim) {
            Integer batch = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
            await().atMost(Duration.ofSeconds(5)).pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(5))
                    .failFast("the claim did not wait for the batch", claim::isDone)
                    .until(() -> jdbc.queryForObject("""
                            SELECT count(*) FROM pg_locks WHERE NOT granted AND ? = ANY(pg_blocking_pids(pid))
                            """, Long.class, batch) == 1);
        }

        private void meet(CyclicBarrier barrier) {
            try {
                barrier.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
                throw new IllegalStateException("The other thread did not come", e);
            }
        }
    }

    @Nested
    class ProcessedEvents {

        @Test
        void should_find_only_processed_ids() {
            insertProcessedEvent("PLACE:1", 0, 1);
            insertProcessedEvent("PLACE:2", 0, 2);
            insertProcessedEvent("CANCEL:1", 3, 1);

            assertThat(journal.findProcessed(Set.of("PLACE:1", "CANCEL:1", "CANCEL:2", "PLACE:3")))
                    .containsExactlyInAnyOrder("PLACE:1", "CANCEL:1");
        }

        @Test
        void should_number_events_from_first_seq() {
            journal.saveProcessed(3, List.of("PLACE:12", "CANCEL:9", "PLACE:10"), 42, FIRST_BATCH);

            assertThat(rows("processed_event", "seq"))
                    .extracting("event_id", "partition_id", "seq", "processed_at")
                    .containsExactly(
                            tuple("PLACE:12", 3, 42L, Timestamp.from(FIRST_BATCH)),
                            tuple("CANCEL:9", 3, 43L, Timestamp.from(FIRST_BATCH)),
                            tuple("PLACE:10", 3, 44L, Timestamp.from(FIRST_BATCH)));
        }

        @Test
        void should_refuse_second_copy_of_an_event() {
            insertProcessedEvent("PLACE:1", 0, 1);

            assertThatThrownBy(() -> journal.saveProcessed(0, List.of("PLACE:2", "PLACE:1"), 2, FIRST_BATCH))
                    .isInstanceOf(DuplicateKeyException.class)
                    .hasMessageContaining("processed_event_pkey");

            assertThat(rows("processed_event", "seq")).extracting("event_id", "seq")
                    .containsExactly(tuple("PLACE:1", 1L));
        }

        private void insertProcessedEvent(String eventId, int partitionId, long seq) {
            jdbc.update("""
                    INSERT INTO processed_event (event_id, partition_id, seq, processed_at) VALUES (?, ?, ?, now())
                    """, eventId, partitionId, seq);
        }
    }

    @Nested
    class OrderChanges {

        @Test
        void should_change_every_given_order_and_no_other() {
            long resting = insertOrder(buy, "ACCEPTED", 0, null);
            long waiting = insertOrder(buy, "ACCEPTED", 0, null);
            long traded = insertOrder(sell, "OPEN", 0, 4L);

            journal.saveOrderChanges(List.of(
                    new OrderChange(traded, OrderStatus.PARTIALLY_FILLED, 120, 4),
                    new OrderChange(resting, OrderStatus.OPEN, 0, 9)), FIRST_BATCH);

            assertThat(rows("orders", "id"))
                    .extracting("id", "status", "filled_quantity", "engine_seq", "processed_at")
                    .containsExactly(
                            tuple(resting, "OPEN", 0L, 9L, Timestamp.from(FIRST_BATCH)),
                            tuple(waiting, "ACCEPTED", 0L, null, null),
                            tuple(traded, "PARTIALLY_FILLED", 120L, 4L, Timestamp.from(FIRST_BATCH)));
        }

        @Test
        void should_keep_first_processed_time_when_order_changes_again() {
            long orderId = insertOrder(buy, "ACCEPTED", 0, null);

            journal.saveOrderChanges(List.of(new OrderChange(orderId, OrderStatus.OPEN, 0, 9)), FIRST_BATCH);
            journal.saveOrderChanges(List.of(new OrderChange(orderId, OrderStatus.FILLED, 10, 9)), SECOND_BATCH);

            assertThat(rows("orders", "id")).extracting("status", "filled_quantity", "engine_seq", "processed_at")
                    .containsExactly(tuple("FILLED", 10L, 9L, Timestamp.from(FIRST_BATCH)));
        }

        @Test
        void should_fail_when_a_changed_order_does_not_exist() {
            long orderId = insertOrder(buy, "ACCEPTED", 0, null);
            List<OrderChange> changes = List.of(
                    new OrderChange(orderId, OrderStatus.OPEN, 0, 9),
                    new OrderChange(orderId + 1, OrderStatus.OPEN, 0, 10));

            assertThatThrownBy(() -> transaction.executeWithoutResult(batch ->
                    journal.saveOrderChanges(changes, FIRST_BATCH)))
                    .isInstanceOf(IncorrectUpdateSemanticsDataAccessException.class)
                    .hasMessageContaining("Changed 1 of 2 orders");

            assertThat(rows("orders", "id")).extracting("id", "status", "engine_seq", "processed_at")
                    .containsExactly(tuple(orderId, "ACCEPTED", null, null));
        }
    }

    @Nested
    class Trades {

        @Test
        void should_save_every_trade() {
            long firstMaker = insertOrder(buy, "FILLED", 10, 2L);
            long secondMaker = insertOrder(buy, "PARTIALLY_FILLED", 6, 5L);
            long taker = insertOrder(new OrderTerms(8, "GAMA", Side.SELL, 9000, 16), "FILLED", 16, 8L);
            long otherMaker = insertOrder(sell, "FILLED", 300, 4L);
            long otherTaker = insertOrder(new OrderTerms(7, "DELT", Side.BUY, 260, 300), "FILLED", 300, 11L);
            List<Trade> trades = List.of(
                    new Trade(1, 8, 1, "GAMA", firstMaker, taker, 9100, 10),
                    new Trade(1, 8, 2, "GAMA", secondMaker, taker, 9050, 6),
                    new Trade(1, 11, 1, "DELT", otherMaker, otherTaker, 250, 300));

            journal.saveTrades(trades, FIRST_BATCH);

            assertThat(jdbc.query("SELECT * FROM trade ORDER BY seq, fill_no", new DataClassRowMapper<>(Trade.class)))
                    .containsExactlyElementsOf(trades);
            assertThat(rows("trade", "seq")).extracting("executed_at").containsOnly(Timestamp.from(FIRST_BATCH));
        }
    }

    private long insertOrder(OrderTerms terms, String status, long filledQuantity, Long engineSeq) {
        return jdbc.queryForObject("""
                INSERT INTO orders (client_order_id, account_id, symbol, side, limit_price, quantity,
                                    status, filled_quantity, engine_seq, accepted_at)
                SELECT 'order-' || count(*), ?, ?, ?, ?, ?, ?, ?, ?, now() FROM orders RETURNING id
                """, Long.class, terms.accountId(), terms.symbol(), terms.side().name(), terms.limitPrice(),
                terms.quantity(), status, filledQuantity, engineSeq);
    }

    private List<Map<String, Object>> rows(String table, String order) {
        return jdbc.queryForList("SELECT * FROM " + table + " ORDER BY " + order);
    }
}
