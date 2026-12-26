package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** Which commands the sweeper of section 4.7 marks as unsent. LostCommandIT follows them to the engine. */
class SweeperIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;

    /** Every command of these tests is sent at 03:00:00.123456. The cut-off of the settings is 5 minutes. */
    private static final Instant EXACTLY_AT_THE_CUT_OFF = Instant.parse("2026-12-25T03:05:00.123456Z");
    private static final Instant ONE_MICROSECOND_LATER = Instant.parse("2026-12-25T03:05:00.123457Z");
    private static final Instant HOURS_LATER = Instant.parse("2026-12-25T09:00:00Z");

    @Autowired
    private ReopenPendingUseCase sweeper;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ExchangeSteps steps;

    private final MatchingEngine engine = MatchingEngine.restore(0, List.of());

    @BeforeEach
    void openAccounts() {
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
        steps.deposit(BOB, "IDR", 1_000_000);
    }

    @Test
    void should_reopen_place_when_order_still_waits_after_cut_off() {
        long order = place(ALICE, Side.BUY, 10);
        sendAll();
        clock.set(ONE_MICROSECOND_LATER);

        assertThat(sweeper.execute()).isEqualTo(1);

        assertThat(unsent()).containsExactly("PLACE:" + order);
    }

    @Test
    void should_leave_young_commands_alone() {
        place(ALICE, Side.BUY, 10);
        sendAll();
        clock.set(EXACTLY_AT_THE_CUT_OFF);

        assertThat(sweeper.execute()).isZero();

        assertThat(unsent()).isEmpty();
    }

    /** The relay has not come to this command yet, for example because Kafka is down. It is no lost command. */
    @Test
    void should_not_count_a_command_when_it_was_never_sent() {
        long order = place(ALICE, Side.BUY, 10);
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isZero();

        assertThat(unsent()).containsExactly("PLACE:" + order);
    }

    /** One order rests in the book, one is filled in part and one is full. The engine has seen all three. */
    @Test
    void should_leave_processed_commands_alone() {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(ALICE, Side.BUY, 40);
        long rest = steps.placeOrder("low", new OrderTerms(ALICE, "ALFA", Side.BUY, 8_000, 10)).order().orderId();
        sendAll();
        settle("PLACE:" + sell, "PLACE:" + buy, "PLACE:" + rest);
        assertThat(states()).containsExactly("PARTIALLY_FILLED", "FILLED", "OPEN");
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isZero();

        assertThat(unsent()).isEmpty();
    }

    @Test
    void should_reopen_cancel_when_order_is_live() {
        long sell = place(BOB, Side.SELL, 100);
        steps.requestCancel(sell);
        sendAll();
        settle("PLACE:" + sell);
        assertThat(states()).containsExactly("OPEN");
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isEqualTo(1);

        assertThat(unsent()).containsExactly("CANCEL:" + sell);
    }

    @Test
    void should_reopen_cancel_when_a_part_of_the_order_is_filled() {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(ALICE, Side.BUY, 40);
        steps.requestCancel(sell);
        sendAll();
        settle("PLACE:" + sell, "PLACE:" + buy);
        assertThat(states()).containsExactly("PARTIALLY_FILLED", "FILLED");
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isEqualTo(1);

        assertThat(unsent()).containsExactly("CANCEL:" + sell);
    }

    /** Nothing is left to cancel, so the sweeper would send this command again for ever. */
    @Test
    void should_leave_cancel_alone_when_order_is_filled() {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(ALICE, Side.BUY, 100);
        steps.requestCancel(sell);
        sendAll();
        settle("PLACE:" + sell, "PLACE:" + buy);
        assertThat(states()).containsExactly("FILLED", "FILLED");
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isZero();

        assertThat(unsent()).isEmpty();
    }

    /** Rule M6 has cancelled the buy, because Bob would trade with himself. His own cancel got lost. */
    @Test
    void should_leave_cancel_alone_when_order_is_cancelled() {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(BOB, Side.BUY, 10);
        steps.requestCancel(buy);
        sendAll();
        settle("PLACE:" + sell, "PLACE:" + buy);
        assertThat(states()).containsExactly("OPEN", "CANCELLED");
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isZero();

        assertThat(unsent()).isEmpty();
    }

    /** Only the engine changes an order, and only the relay sends a command. */
    @Test
    void should_change_only_the_sent_time_when_it_opens_commands() {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(ALICE, Side.BUY, 40);
        steps.requestCancel(sell);
        sendAll();
        settle("PLACE:" + sell);
        List<String> stored = everythingButTheSentTime();
        clock.set(HOURS_LATER);

        assertThat(sweeper.execute()).isEqualTo(2);

        assertThat(unsent()).containsExactly("PLACE:" + buy, "CANCEL:" + sell);
        assertThat(everythingButTheSentTime()).isEqualTo(stored);
    }

    private long place(long accountId, Side side, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, "ALFA", side, 9_000, quantity))
                .order().orderId();
    }

    /** Does the work of the relay. */
    private void sendAll() {
        jdbc.update("UPDATE outbox SET published_at = '2026-12-25T03:00:00.123456Z' WHERE published_at IS NULL");
    }

    /** The other commands got lost on the way. */
    private void settle(String... eventIds) {
        List<OrderCommand> commands = Stream.of(eventIds)
                .map(id -> jdbc.queryForObject("SELECT payload FROM outbox WHERE event_id = ?", String.class, id))
                .map(codec::read).toList();
        assertThat(settleBatch.execute(new SettleBatchCommand(0, 0, commands, engine)).processed())
                .isEqualTo(eventIds.length);
    }

    private List<String> states() {
        return jdbc.queryForList("SELECT status FROM orders ORDER BY id", String.class);
    }

    private List<String> unsent() {
        return jdbc.queryForList("SELECT event_id FROM outbox WHERE published_at IS NULL ORDER BY id", String.class);
    }

    private List<String> everythingButTheSentTime() {
        return Stream.of("outbox", "orders", "processed_event", "trade", "ledger_txn", "ledger_entry", "balance",
                        "engine_partition")
                .flatMap(table -> jdbc.queryForList("""
                        SELECT '%1$s ' || (to_jsonb(t) - 'published_at')::text FROM %1$s t ORDER BY 1
                        """.formatted(table), String.class).stream())
                .toList();
    }
}
