package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.drill.JournalCheck.StoredOrder;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * What the checks read from the real database. Where a test does not call the engine, it writes the results of the
 * engine itself.
 */
class JournalCheckIT extends IntegrationTest {

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private TransactionTemplate transaction;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    private final ClientJournal journal = new ClientJournal();
    private final JournalCheck check = new JournalCheck(journal, this::read);

    @BeforeEach
    void openAccounts() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.deposit(8, "ALFA", 100);
    }

    @Test
    void should_read_every_order_with_its_terms_and_its_state() {
        long buy = place("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
        long sell = place("b-1", new OrderTerms(8, "ALFA", Side.SELL, 9_300, 50));
        jdbc.update("UPDATE orders SET status = 'PARTIALLY_FILLED', filled_quantity = 20, engine_seq = 2 WHERE id = ?",
                sell);

        assertThat(read().orders()).containsExactlyInAnyOrder(
                new StoredOrder(buy, new PlaceOrderRequest(7L, "a-1", "ALFA", OrderSide.BUY, 9_100L, 100L),
                        OrderStatus.ACCEPTED, false),
                new StoredOrder(sell, new PlaceOrderRequest(8L, "b-1", "ALFA", OrderSide.SELL, 9_300L, 50L),
                        OrderStatus.PARTIALLY_FILLED, false));
    }

    /** The second cancel still waits. The last row belongs to another order, whose id only looks like the third one. */
    @Test
    void should_read_for_each_order_if_its_cancel_command_was_processed() {
        long processed = place("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        long waiting = place("a-2", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        long similar = place("a-3", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        steps.requestCancel(processed);
        steps.requestCancel(waiting);
        jdbc.update("""
                INSERT INTO processed_event
                VALUES (?, 0, 1, now()), (?, 0, 2, now()), (?, 0, 3, now()), (?, 0, 4, now())
                """, "PLACE:" + processed, "CANCEL:" + processed, "PLACE:" + waiting, "CANCEL:" + similar + "0");

        assertThat(read().orders()).extracting(StoredOrder::orderId, StoredOrder::cancelProcessed)
                .containsExactlyInAnyOrder(tuple(processed, true), tuple(waiting, false), tuple(similar, false));
    }

    /** The cancel command is in the outbox, and the engine did what it says. But it did not come from a client. */
    @Test
    void should_report_C7_when_the_engine_processed_a_cancel_that_no_client_sent() {
        long orderId = placeAsClient("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
        steps.requestCancel(orderId);
        settleTheCommandsOfTheOutbox();

        assertThat(statusOf(orderId)).isEqualTo("CANCELLED");
        assertThat(check.checkAfterDraining()).singleElement()
                .satisfies(finding -> assertThat(finding.check()).isEqualTo("C7"))
                .satisfies(finding -> assertThat(finding.detail()).contains("orderId=" + orderId + ","));
    }

    /** Account 7 would trade with itself. So the engine cancels its second order, and no client asks for that. */
    @Test
    void should_stay_silent_when_the_engine_cancelled_an_order_by_rule_M6() {
        steps.deposit(7, "ALFA", 100);
        long maker = placeAsClient("a-1", new OrderTerms(7, "ALFA", Side.SELL, 9_100, 100));
        long taker = placeAsClient("a-2", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
        settleTheCommandsOfTheOutbox();

        assertThat(statusOf(maker)).isEqualTo("OPEN");
        assertThat(statusOf(taker)).isEqualTo("CANCELLED");
        assertThat(check.checkAfterDraining()).isEmpty();
    }

    /**
     * Pending means that the order is live and that the engine has not processed the command, section 4.7. Here these
     * are the cancels of the open and of the partly filled order, and the place command of the last one.
     */
    @Test
    void should_count_only_the_commands_that_are_pending() {
        long processed = place("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        steps.requestCancel(processed);
        jdbc.update("INSERT INTO processed_event VALUES (?, 0, 1, now())", "PLACE:" + processed);
        jdbc.update("UPDATE orders SET status = 'OPEN', engine_seq = 1 WHERE id = ?", processed);
        long filled = place("a-2", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        steps.requestCancel(filled);
        jdbc.update("UPDATE orders SET status = 'FILLED', filled_quantity = 10, engine_seq = 2 WHERE id = ?", filled);
        long partlyFilled = place("a-3", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));
        steps.requestCancel(partlyFilled);
        jdbc.update("INSERT INTO processed_event VALUES (?, 0, 3, now())", "PLACE:" + partlyFilled);
        jdbc.update("UPDATE orders SET status = 'PARTIALLY_FILLED', filled_quantity = 4, engine_seq = 3 WHERE id = ?",
                partlyFilled);
        place("a-4", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 10));

        assertThat(read().pendingCommands()).isEqualTo(3);
    }

    /**
     * A request that the client gave up can still store its order. If it came between the two questions, the order
     * would wait in a system that looks drained. The lock holds the second question back until the order is there.
     */
    @Test
    void should_read_orders_and_pending_commands_from_the_same_moment() throws Exception {
        CompletableFuture<Database> answer = transaction.execute(open -> {
            jdbc.execute("LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE");
            CompletableFuture<Database> reading = CompletableFuture.supplyAsync(this::read);
            await().atMost(Duration.ofSeconds(60)).until(() -> reading.isDone() || isWaitingForTheOutbox());
            place("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
            return reading;
        });

        Database before = answer.get(60, TimeUnit.SECONDS);
        assertThat(before.orders()).isEmpty();
        assertThat(before.pendingCommands()).isZero();
        assertThat(read().orders()).hasSize(1);
        assertThat(read().pendingCommands()).isEqualTo(1);
    }

    private boolean isWaitingForTheOutbox() {
        return jdbc.queryForObject("SELECT count(*) FROM pg_locks WHERE relation = 'outbox'::regclass AND NOT granted",
                Long.class) > 0;
    }

    private Database read() {
        return Database.read(jdbc.getDataSource());
    }

    /** The journal gets the order and its reply, as if a client had sent it over HTTP. */
    private long placeAsClient(String clientOrderId, OrderTerms terms) {
        long orderId = place(clientOrderId, terms);
        PlaceOrderRequest order = new PlaceOrderRequest(terms.accountId(), clientOrderId, terms.symbol(),
                OrderSide.valueOf(terms.side().name()), terms.limitPrice(), terms.quantity());
        journal.write(journal.write(new Place(order)), JournalCheckSetup.stored(orderId, order));
        return orderId;
    }

    /** What the relay and the consumer do. ALFA belongs to partition 0. */
    private void settleTheCommandsOfTheOutbox() {
        List<OrderCommand> commands = jdbc.queryForList("SELECT payload FROM outbox ORDER BY id", String.class).stream()
                .map(codec::read).toList();
        new RunEngineService(claimPartition, settleBatch, clock).execute(0, commands);
    }

    private String statusOf(long orderId) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
    }

    private long place(String clientOrderId, OrderTerms terms) {
        return steps.placeOrder(clientOrderId, terms).order().orderId();
    }
}
