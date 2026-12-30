package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/** What the engine stores. The helpers at the end store the accounts, orders and holds that it needs. */
class SettleBatchIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final Instant BATCH_TIME = Instant.parse("2026-12-25T09:00:00.000001Z");

    /** Bob sells 100 at 9,000, and Alice buys 100 at 9,100. */
    private static final OrderTerms BOB_SELLS = new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100);
    private static final OrderTerms ALICE_BUYS = new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, 100);

    private final MatchingEngine engine = MatchingEngine.restore(0, List.of());

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private PostLedgerPort ledger;

    @Autowired
    private TransactionTemplate transaction;

    /** Each partition has its own epoch. Partition 0, the one of ALFA, has the epoch 5. */
    @BeforeEach
    void openAccounts() {
        jdbc.update("UPDATE engine_partition SET epoch = 5 + partition_id");
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
        post(Postings.deposit(new Deposit("alice-1", ALICE, "IDR", 1_000_000)),
                Postings.deposit(new Deposit("bob-1", BOB, "ALFA", 100)));
    }

    /** Partition 0 has given no number yet, so the two orders get 1 and 2. */
    @Test
    void should_settle_the_worked_example() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand buy = place(ALICE_BUYS);

        assertThat(settle(sell, buy)).isEqualTo(new BatchOutcome(2, 1, 0, 0));

        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 100 0", "7 IDR 100000 0",
                "8 ALFA 0 0", "8 IDR 900000 0");
        assertThat(linesAfterTheDeposits()).containsExactlyInAnyOrder(
                "HOLD:" + sell.orderId() + " 1 8 ALFA AVAILABLE -100",
                "HOLD:" + sell.orderId() + " 2 8 ALFA HELD 100",
                "HOLD:" + buy.orderId() + " 1 7 IDR AVAILABLE -910000",
                "HOLD:" + buy.orderId() + " 2 7 IDR HELD 910000",
                "TRADE:0:2:1 1 7 IDR HELD -910000",
                "TRADE:0:2:1 2 8 IDR AVAILABLE 900000",
                "TRADE:0:2:1 3 8 ALFA HELD -100",
                "TRADE:0:2:1 4 7 ALFA AVAILABLE 100",
                "TRADE:0:2:1 5 7 IDR AVAILABLE 10000");
        assertThat(orders()).containsExactly(
                sell.orderId() + " FILLED 100 1 2026-12-25 09:00:00.000001",
                buy.orderId() + " FILLED 100 2 2026-12-25 09:00:00.000001");
        assertThat(trades()).containsExactly("0 2 1 ALFA " + sell.orderId() + " " + buy.orderId()
                + " 9000 100 2026-12-25 09:00:00.000001");
    }

    @Test
    void should_give_back_the_open_rest_when_order_of_an_earlier_batch_is_cancelled() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand buy = place(new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, 40));
        settle(sell, buy);

        assertThat(settle(requestCancel(sell))).isEqualTo(new BatchOutcome(1, 0, 0, 0));

        assertThat(orders()).containsExactly(
                sell.orderId() + " CANCELLED 40 1 2026-12-25 09:00:00.000001",
                buy.orderId() + " FILLED 40 2 2026-12-25 09:00:00.000001");
        assertThat(linesAfterTheDeposits()).contains(
                "RELEASE:" + sell.orderId() + " 1 8 ALFA HELD -60",
                "RELEASE:" + sell.orderId() + " 2 8 ALFA AVAILABLE 60");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 40 0", "7 IDR 640000 0",
                "8 ALFA 60 0", "8 IDR 360000 0");
    }

    /** Partition 0 stands at 40. The cancel at the start comes too early, and the second sell is a copy. */
    @Test
    void should_advance_sequence_by_the_number_of_processed_commands() {
        jdbc.update("UPDATE engine_partition SET last_seq = 40 + 10 * partition_id");
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand buy = place(ALICE_BUYS);

        settle(requestCancel(buy), sell, sell, buy, requestCancel(sell));

        assertThat(processedEvents()).containsExactly(
                "PLACE:" + sell.orderId() + " 0 41 2026-12-25 09:00:00.000001",
                "PLACE:" + buy.orderId() + " 0 42 2026-12-25 09:00:00.000001",
                "CANCEL:" + sell.orderId() + " 0 43 2026-12-25 09:00:00.000001");
        assertThat(lastSequences()).containsExactly(43L, 50L, 60L, 70L);
    }

    @Test
    void should_use_a_sequence_number_when_batch_changes_no_order() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand buy = place(ALICE_BUYS);
        settle(sell, buy);

        assertThat(settle(requestCancel(sell))).isEqualTo(new BatchOutcome(1, 0, 0, 0));

        assertThat(processedEvents()).hasSize(3)
                .last().isEqualTo("CANCEL:" + sell.orderId() + " 0 3 2026-12-25 09:00:00.000001");
        assertThat(lastSequences()).containsExactly(3L, 0L, 0L, 0L);
        assertThat(orders()).containsExactly(
                sell.orderId() + " FILLED 100 1 2026-12-25 09:00:00.000001",
                buy.orderId() + " FILLED 100 2 2026-12-25 09:00:00.000001");
        assertThat(balances()).contains("8 ALFA 0 0", "8 IDR 900000 0");
    }

    @Test
    void should_count_skips_and_trades() {
        OrderCommand firstSell = place(new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 60));
        OrderCommand secondSell = place(new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 40));
        OrderCommand buy = place(ALICE_BUYS);
        OrderCommand lowBuy = place(new OrderTerms(ALICE, "ALFA", Side.BUY, 100, 5));

        assertThat(settle(firstSell, firstSell, requestCancel(lowBuy), secondSell, buy, firstSell, buy, lowBuy))
                .isEqualTo(new BatchOutcome(4, 2, 3, 1));
    }

    /** Kafka delivers a batch again when the engine stopped after the commit. */
    @Test
    void should_change_nothing_when_all_commands_are_duplicates() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand buy = place(ALICE_BUYS);
        settle(sell, buy);
        Map<String, List<Map<String, Object>>> before = stored();

        assertThat(settle(sell, buy)).isEqualTo(new BatchOutcome(0, 0, 2, 0));

        assertThat(stored()).isEqualTo(before);
    }

    /** Alice has no hold, so the ledger fails after it has stored its lines and changed the other balances. */
    @Test
    void should_store_nothing_when_ledger_fails() {
        OrderCommand sell = place(BOB_SELLS);
        long buyId = insertOrder(ALICE_BUYS);
        OrderCommand buy = store(new OrderCommand.Place("PLACE:" + buyId, buyId, ALICE_BUYS));
        Map<String, List<Map<String, Object>>> before = stored();

        assertThatThrownBy(() -> settle(sell, buy)).isInstanceOf(InsufficientFundsException.class);

        assertThat(stored()).isEqualTo(before);
        assertThat(processedEvents()).isEmpty();
        assertThat(trades()).isEmpty();
        assertThat(lastSequences()).containsOnly(0L);
        assertThat(pending()).containsExactly(sell.eventId(), buy.eventId());
    }

    @Test
    void should_refuse_when_epoch_is_old() {
        OrderCommand sell = place(BOB_SELLS);
        jdbc.update("UPDATE engine_partition SET epoch = 6 WHERE partition_id = 0");
        Map<String, List<Map<String, Object>>> before = stored();

        assertThatThrownBy(() -> settle(sell))
                .isInstanceOf(PartitionFencedException.class)
                .hasMessage("Epoch 5 of partition 0 is over, because another engine took the partition");

        assertThat(stored()).isEqualTo(before);
    }

    @Test
    void should_leave_cancel_pending_when_place_is_missing() {
        OrderCommand sell = place(BOB_SELLS);
        OrderCommand cancel = requestCancel(sell);
        Map<String, List<Map<String, Object>>> before = stored();

        assertThat(settle(cancel)).isEqualTo(new BatchOutcome(0, 0, 0, 1));

        assertThat(pending()).containsExactly(sell.eventId(), cancel.eventId());
        assertThat(stored()).isEqualTo(before);
    }

    private BatchOutcome settle(OrderCommand... commands) {
        clock.set(BATCH_TIME);
        return settleBatch.execute(new SettleBatchCommand(0, 5, List.of(commands), engine));
    }

    private List<String> balances() {
        return rows("account_id, asset, available, held", "balance ORDER BY account_id, asset");
    }

    private List<String> linesAfterTheDeposits() {
        return rows("txn_ref, line_no, account_id, asset, bucket, amount",
                "ledger_entry WHERE txn_ref NOT LIKE 'DEPOSIT:%'");
    }

    private List<String> orders() {
        return rows("id, status, filled_quantity, engine_seq, processed_at AT TIME ZONE 'UTC'", "orders ORDER BY id");
    }

    private List<String> trades() {
        return rows("partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity, "
                + "executed_at AT TIME ZONE 'UTC'", "trade ORDER BY seq, fill_no");
    }

    private List<String> processedEvents() {
        return rows("event_id, partition_id, seq, processed_at AT TIME ZONE 'UTC'", "processed_event ORDER BY seq");
    }

    private List<Long> lastSequences() {
        return jdbc.queryForList("SELECT last_seq FROM engine_partition ORDER BY partition_id", Long.class);
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }

    /** Every table that the engine writes. */
    private Map<String, List<Map<String, Object>>> stored() {
        return Stream.of("engine_partition", "processed_event", "orders", "trade", "ledger_txn", "ledger_entry",
                "balance").collect(Collectors.toMap(Function.identity(),
                        table -> jdbc.queryForList("SELECT * FROM " + table + " t ORDER BY t")));
    }

    /** The commands that still have to take effect: the order is live, and the engine has not processed them. */
    private List<String> pending() {
        return jdbc.queryForList("""
                SELECT x.event_id FROM outbox x JOIN orders o ON o.id = x.order_id
                WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
                  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
                ORDER BY x.id
                """, String.class);
    }

    /** What the intake stores: the order, its hold and its command. */
    private OrderCommand place(OrderTerms terms) {
        long orderId = insertOrder(terms);
        post(Postings.hold(orderId, terms));
        return store(new OrderCommand.Place("PLACE:" + orderId, orderId, terms));
    }

    private OrderCommand requestCancel(OrderCommand place) {
        return store(new OrderCommand.Cancel("CANCEL:" + place.orderId(), place.orderId()));
    }

    private long insertOrder(OrderTerms terms) {
        return jdbc.queryForObject("""
                INSERT INTO orders (client_order_id, account_id, symbol, side, limit_price, quantity, accepted_at)
                SELECT 'order-' || count(*), ?, ?, ?, ?, ?, now() FROM orders RETURNING id
                """, Long.class, terms.accountId(), terms.symbol(), terms.side().name(), terms.limitPrice(),
                terms.quantity());
    }

    private OrderCommand store(OrderCommand command) {
        jdbc.update("""
                INSERT INTO outbox (event_id, order_id, partition_id, message_key, payload, created_at)
                VALUES (?, ?, 0, 'ALFA', '{}', now())
                """, command.eventId(), command.orderId());
        return command;
    }

    private void post(Posting... postings) {
        transaction.executeWithoutResult(status -> ledger.post(List.of(postings), clock.instant()));
    }
}
