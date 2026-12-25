package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.PostLedgerPort;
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

/** What TX-2 stores. The helpers at the end store the accounts, orders and holds that it needs. */
class SettleBatchIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final Instant BATCH_TIME = Instant.parse("2026-12-25T09:00:00.000001Z");

    private static final OrderTerms BOB_SELLS = new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100);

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

    /** Every table that TX-2 writes. */
    private Map<String, List<Map<String, Object>>> stored() {
        return Stream.of("engine_partition", "processed_event", "orders", "trade", "ledger_txn", "ledger_entry",
                "balance").collect(Collectors.toMap(Function.identity(),
                        table -> jdbc.queryForList("SELECT * FROM " + table + " t ORDER BY t")));
    }

    /** The commands that still have to take effect, by the rule of section 4.7. */
    private List<String> pending() {
        return jdbc.queryForList("""
                SELECT x.event_id FROM outbox x JOIN orders o ON o.id = x.order_id
                WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
                  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
                ORDER BY x.id
                """, String.class);
    }

    /** What TX-1 stores: the order, its hold and its command. */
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
