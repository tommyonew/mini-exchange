package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.matching.LiveOrder;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

/** An engine takes partition 0 after an older engine with the epoch 5. */
class ClaimPartitionIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final OrderTerms BOB_SELLS = new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100);

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private PostLedgerPort ledger;

    @Autowired
    private TransactionTemplate transaction;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    @BeforeEach
    void openAccounts() {
        jdbc.update("UPDATE engine_partition SET epoch = 5 + partition_id");
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
        transaction.executeWithoutResult(status -> ledger.post(List.of(
                Postings.deposit(new Deposit("alice-1", ALICE, "IDR", 1_000_000)),
                Postings.deposit(new Deposit("bob-1", BOB, "ALFA", 100))), clock.instant()));
    }

    /** The first order of Alice is filled, and the engine does not know the second one yet. So neither is live. */
    @Test
    void should_return_the_new_epoch_and_the_live_orders() {
        OrderCommand sell = place(BOB_SELLS);
        settle(5, engineWith(List.of()), sell, place(aliceBuys(40)));
        place(aliceBuys(10));

        assertThat(claimPartition.execute(0))
                .isEqualTo(new PartitionClaim(6, List.of(new LiveOrder(sell.orderId(), BOB_SELLS, 40, 1))));

        assertThat(epochs()).containsExactly(6L, 6L, 7L, 8L);
    }

    /** The batch has done all its work when the claim starts, but it commits only when the claim waits for it. */
    @RepeatedTest(50)
    void should_go_on_after_the_running_batch_when_it_waited() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand firstBuy = place(aliceBuys(40));
        OrderCommand secondBuy = place(aliceBuys(60));
        CyclicBarrier batchIsSettled = new CyclicBarrier(2);
        CompletableFuture<PartitionClaim> waiting = CompletableFuture.supplyAsync(() -> {
            meet(batchIsSettled);
            return claimPartition.execute(0);
        });

        transaction.executeWithoutResult(runningBatch -> {
            settle(5, engineWith(List.of()), sell, firstBuy);
            meet(batchIsSettled);
            assertThatItWaitsForThisTransaction(waiting);
        });

        PartitionClaim claim = waiting.join();
        assertThat(claim).isEqualTo(new PartitionClaim(6, List.of(new LiveOrder(sell.orderId(), BOB_SELLS, 40, 1))));
        assertThat(settle(claim.epoch(), engineWith(claim.liveOrders()), secondBuy))
                .isEqualTo(new BatchOutcome(1, 1, 0, 0));
        assertThat(jdbc.queryForList("SELECT concat_ws(' ', seq, maker_order_id, quantity) FROM trade ORDER BY seq",
                String.class)).containsExactly("2 " + sell.orderId() + " 40", "3 " + sell.orderId() + " 60");
    }

    /** The other direction. The claim has raised the epoch, but it commits only when the batch waits for it. */
    @RepeatedTest(50)
    void should_refuse_the_batch_when_it_waited_for_a_claim() {
        OrderCommand sell = place(BOB_SELLS);
        List<String> before = stored();
        CyclicBarrier partitionIsClaimed = new CyclicBarrier(2);
        CompletableFuture<BatchOutcome> waiting = CompletableFuture.supplyAsync(() -> {
            meet(partitionIsClaimed);
            return settle(5, engineWith(List.of()), sell);
        });

        transaction.executeWithoutResult(runningClaim -> {
            claimPartition.execute(0);
            meet(partitionIsClaimed);
            assertThatItWaitsForThisTransaction(waiting);
        });

        assertThat(waiting).failsWithin(HANG_LIMIT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PartitionFencedException.class);
        assertThat(stored()).isEqualTo(before);
        assertThat(epochs()).containsExactly(6L, 6L, 7L, 8L);
    }

    /** One transaction for both steps. Otherwise a claim that failed would still stop the engine of the partition. */
    @Test
    void should_keep_the_old_epoch_when_live_orders_cannot_be_loaded() {
        doThrow(new QueryTimeoutException("planted")).when(partitions).findLiveOrders(0);

        assertThatThrownBy(() -> claimPartition.execute(0)).isInstanceOf(QueryTimeoutException.class);

        assertThat(epochs()).containsExactly(5L, 6L, 7L, 8L);
    }

    private BatchOutcome settle(long epoch, MatchingEngine engine, OrderCommand... commands) {
        return settleBatch.execute(new SettleBatchCommand(0, epoch, List.of(commands), engine));
    }

    private static MatchingEngine engineWith(List<LiveOrder> liveOrders) {
        return MatchingEngine.restore(0, liveOrders);
    }

    private static OrderTerms aliceBuys(long quantity) {
        return new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, quantity);
    }

    private List<Long> epochs() {
        return jdbc.queryForList("SELECT epoch FROM engine_partition ORDER BY partition_id", Long.class);
    }

    /** Every row that a batch can write, without the epoch. */
    private List<String> stored() {
        return jdbc.queryForList("""
                SELECT 'last_seq ' || partition_id || ' ' || last_seq FROM engine_partition
                UNION ALL SELECT 'processed_event ' || p FROM processed_event p
                UNION ALL SELECT 'orders ' || o FROM orders o
                UNION ALL SELECT 'trade ' || t FROM trade t
                UNION ALL SELECT 'ledger_txn ' || l FROM ledger_txn l
                UNION ALL SELECT 'ledger_entry ' || e FROM ledger_entry e
                UNION ALL SELECT 'balance ' || b FROM balance b
                ORDER BY 1
                """, String.class);
    }

    private OrderCommand place(OrderTerms terms) {
        long orderId = jdbc.queryForObject("""
                INSERT INTO orders (client_order_id, account_id, symbol, side, limit_price, quantity, accepted_at)
                SELECT 'order-' || count(*), ?, ?, ?, ?, ?, now() FROM orders RETURNING id
                """, Long.class, terms.accountId(), terms.symbol(), terms.side().name(), terms.limitPrice(),
                terms.quantity());
        transaction.executeWithoutResult(status ->
                ledger.post(List.of(Postings.hold(orderId, terms)), clock.instant()));
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms);
    }

    /** Awaitility asks in a thread of its own, so on a connection outside of this transaction. */
    private void assertThatItWaitsForThisTransaction(CompletableFuture<?> other) {
        Integer thisOne = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
        await().atMost(HANG_LIMIT).pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(5))
                .until(() -> other.isDone() || jdbc.queryForObject("""
                        SELECT count(*) FROM pg_locks WHERE NOT granted AND ? = ANY(pg_blocking_pids(pid))
                        """, Long.class, thisOne) == 1);
        assertThat(other).as("the other transaction while this one runs").isNotDone();
    }

    private static void meet(CyclicBarrier barrier) {
        try {
            barrier.await(HANG_LIMIT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
            throw new IllegalStateException("The other thread did not come", e);
        }
    }
}
