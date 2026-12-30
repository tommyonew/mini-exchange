package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.list;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.dao.IncorrectUpdateSemanticsDataAccessException;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** An engine is dropped and built again from the database. ALFA belongs to partition 0. */
@ExtendWith(OutputCaptureExtension.class)
class RunEngineIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final OrderCommand UNKNOWN_SELL =
            new OrderCommand.Place("PLACE:0", 0, new OrderTerms(BOB, "ALFA", Side.SELL, 8_900, 100));
    private static final BatchOutcome ONE_RESTS = new BatchOutcome(1, 0, 0, 0);
    private static final BatchOutcome ONE_TRADES = new BatchOutcome(1, 1, 0, 0);

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private RunEngineUseCase engineOfSpring;

    @Autowired
    private ExchangeSteps steps;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    private RunEngineService runEngine;

    /** The bean of Spring may still hold an engine of an earlier test, so each test starts with a new service. */
    @BeforeEach
    void startWithoutAnEngine() {
        runEngine = startService();
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
    }

    /**
     * The order in the middle is unknown to the database, but the book has it when the batch fails.
     * It is cheaper than the order of Bob. So the order of Alice would meet it if the engine stayed.
     */
    @Test
    void should_trade_correctly_when_engine_was_rebuilt_between_two_orders() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        assertThatItSettles(List.of(sell), ONE_RESTS);
        assertThatThrownBy(() -> runEngine.execute(0, List.of(UNKNOWN_SELL)))
                .isInstanceOf(IncorrectUpdateSemanticsDataAccessException.class);

        OrderCommand buy = place(ALICE, Side.BUY, 9_100, 40);
        assertThatItSettles(List.of(buy), ONE_TRADES);

        assertThat(partition()).isEqualTo("epoch 2, last number 2");
        assertThat(trades()).containsExactly("2 1 ALFA " + sell.orderId() + " " + buy.orderId() + " 9000 40");
        assertThat(orders()).containsExactly(
                sell.orderId() + " PARTIALLY_FILLED 40 1", buy.orderId() + " FILLED 40 2");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 40 0", "7 IDR 640000 0",
                "8 ALFA 0 60", "8 IDR 360000 0");
    }

    /** Kafka delivers the failed batch again. At the lost commit, the order of Bob had already left the book. */
    @Test
    void should_store_each_effect_once_when_commit_failed_and_batch_comes_again() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        runEngine.execute(0, List.of(sell));
        List<OrderCommand> batch = List.of(place(ALICE, Side.BUY, 9_100, 40), requestCancel(sell));
        loseTheConnectionBeforeTheNextCommit();
        assertThatThrownBy(() -> runEngine.execute(0, batch))
                .isInstanceOf(DataAccessResourceFailureException.class).hasMessageContaining("Unable to commit");
        assertThat(processedEvents()).containsExactly(sell.eventId() + " 1");

        assertThatItSettles(batch, new BatchOutcome(2, 1, 0, 0));
        assertThatItSettles(batch, new BatchOutcome(0, 0, 2, 0));

        long buyId = batch.get(0).orderId();
        assertThat(partition()).isEqualTo("epoch 2, last number 3");
        assertThat(processedEvents()).containsExactly(
                sell.eventId() + " 1", "PLACE:" + buyId + " 2", "CANCEL:" + sell.orderId() + " 3");
        assertThat(trades()).containsExactly("2 1 ALFA " + sell.orderId() + " " + buyId + " 9000 40");
        assertThat(orders()).containsExactly(sell.orderId() + " CANCELLED 40 1", buyId + " FILLED 40 2");
        assertThat(rows("ref", "ledger_txn WHERE kind IN ('TRADE', 'RELEASE') ORDER BY ref"))
                .containsExactly("RELEASE:" + sell.orderId(), "TRADE:0:2:1");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 40 0", "7 IDR 640000 0",
                "8 ALFA 60 0", "8 IDR 360000 0");
    }

    @Test
    void should_not_log_the_batch_when_commit_failed(CapturedOutput output) {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        loseTheConnectionBeforeTheNextCommit();

        assertThatThrownBy(() -> runEngine.execute(0, List.of(sell)));

        assertThat(output).doesNotContain("settled");
    }

    /** The other service has sold 60 of 100. An old book would still sell 60 to the second order. */
    @Test
    void should_see_the_trades_of_the_other_engine_when_it_was_refused_once() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        runEngine.execute(0, List.of(sell));
        OrderCommand firstBuy = place(ALICE, Side.BUY, 9_000, 60);
        startService().execute(0, List.of(firstBuy));
        OrderCommand secondBuy = place(ALICE, Side.BUY, 9_000, 50);
        assertThatThrownBy(() -> runEngine.execute(0, List.of(secondBuy)))
                .isInstanceOf(PartitionFencedException.class);

        assertThatItSettles(List.of(secondBuy), ONE_TRADES);

        assertThat(partition()).isEqualTo("epoch 3, last number 3");
        assertThat(trades()).containsExactly(
                "2 1 ALFA " + sell.orderId() + " " + firstBuy.orderId() + " 9000 60",
                "3 1 ALFA " + sell.orderId() + " " + secondBuy.orderId() + " 9000 40");
        assertThat(balances()).contains("7 ALFA 100 0", "7 IDR 10000 90000", "8 ALFA 0 0", "8 IDR 900000 0");
    }

    /** Without the lock, the two threads would also take the partition from each other. */
    @RepeatedTest(50)
    void should_store_each_effect_once_when_two_threads_hold_the_same_batch() {
        List<OrderCommand> batch = List.of(place(BOB, Side.SELL, 9_000, 100), place(ALICE, Side.BUY, 9_000, 40));
        CyclicBarrier start = new CyclicBarrier(2);
        Supplier<BatchOutcome> run = () -> {
            meet(start);
            return runEngine.execute(0, batch);
        };

        CompletableFuture<List<BatchOutcome>> both =
                CompletableFuture.supplyAsync(run).thenCombine(CompletableFuture.supplyAsync(run), List::of);

        assertThat(both).succeedsWithin(HANG_LIMIT).asInstanceOf(list(BatchOutcome.class))
                .containsExactlyInAnyOrder(new BatchOutcome(2, 1, 0, 0), new BatchOutcome(0, 0, 2, 0));
        assertThat(partition()).isEqualTo("epoch 1, last number 2");
        assertThat(balances()).contains("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
    }

    /**
     * With the bean of Spring, because only its proxies open the transactions. The first call fails too, so that the
     * bean has no engine of another test.
     */
    @Test
    void should_keep_the_claim_when_the_batch_is_rolled_back() {
        assertThatThrownBy(() -> engineOfSpring.execute(0, List.of(UNKNOWN_SELL)));
        jdbc.update("UPDATE engine_partition SET epoch = 40");

        assertThatThrownBy(() -> engineOfSpring.execute(0, List.of(UNKNOWN_SELL)))
                .isInstanceOf(IncorrectUpdateSemanticsDataAccessException.class);

        assertThat(partition()).isEqualTo("epoch 41, last number 0");
        assertThat(processedEvents()).isEmpty();
    }

    /** Only partitions 0 to 3 exist. The commands must not get lost, so they are not skipped. */
    @Test
    void should_fail_when_partition_is_unknown() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);

        assertThatThrownBy(() -> runEngine.execute(4, List.of(sell)))
                .isInstanceOf(EmptyResultDataAccessException.class);

        assertThat(processedEvents()).isEmpty();
        assertThat(orders()).containsExactly(sell.orderId() + " ACCEPTED 0");
    }

    private void assertThatItSettles(List<OrderCommand> batch, BatchOutcome expected) {
        assertThatCode(() -> assertThat(runEngine.execute(0, batch)).isEqualTo(expected)).doesNotThrowAnyException();
    }

    private RunEngineService startService() {
        return new RunEngineService(claimPartition, settleBatch, clock);
    }

    /** All statements of the batch have run. Then PostgreSQL ends the connection, so only the commit fails. */
    private void loseTheConnectionBeforeTheNextCommit() {
        doAnswer(lastStep -> {
            lastStep.callRealMethod();
            Integer backend = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
            return CompletableFuture.supplyAsync(() -> jdbc.queryForObject(
                    "SELECT pg_terminate_backend(?, 60000)", Boolean.class, backend)).thenAccept(ended ->
                    assertThat(ended).as("the connection is lost").isTrue()).join();
        }).doCallRealMethod().when(partitions).advanceSequence(anyInt(), anyLong());
    }

    private static void meet(CyclicBarrier barrier) {
        try {
            barrier.await(HANG_LIMIT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
            throw new IllegalStateException("The other thread did not come", e);
        }
    }

    private OrderCommand place(long accountId, Side side, long limitPrice, long quantity) {
        OrderTerms terms = new OrderTerms(accountId, "ALFA", side, limitPrice, quantity);
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        long orderId = steps.placeOrder("order-" + number, terms).order().orderId();
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms);
    }

    private OrderCommand requestCancel(OrderCommand place) {
        steps.requestCancel(place.orderId());
        return new OrderCommand.Cancel("CANCEL:" + place.orderId(), place.orderId());
    }

    private String partition() {
        return jdbc.queryForObject("SELECT format('epoch %s, last number %s', epoch, last_seq) "
                + "FROM engine_partition WHERE partition_id = 0", String.class);
    }

    private List<String> processedEvents() {
        return rows("event_id, seq", "processed_event ORDER BY seq");
    }

    private List<String> trades() {
        return rows("seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity",
                "trade ORDER BY seq, fill_no");
    }

    private List<String> orders() {
        return rows("id, status, filled_quantity, engine_seq", "orders ORDER BY id");
    }

    private List<String> balances() {
        return rows("account_id, asset, available, held", "balance ORDER BY account_id, asset");
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
