package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** What is stored when commands that belong together come in one batch. A batch has up to 20 of them, section 5.4. */
class FullBatchIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final long CAROL = 9;

    /** Carol can pay for exactly one order of 10 shares at 9,000. */
    private static final int CASH_OF_CAROL = 90_000;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private ExchangeSteps steps;

    private RunEngineService runEngine;

    /** The bean of Spring may still hold an engine of an earlier test, so each test starts with a new service. */
    @BeforeEach
    void openAccounts() {
        runEngine = startService();
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
        steps.deposit(CAROL, "IDR", CASH_OF_CAROL);
    }

    /** The sell is new, trades and is cancelled in one transaction. Only its last state may reach its row. */
    @Test
    void should_give_back_the_open_rest_when_an_order_its_trade_and_its_cancel_are_in_one_batch() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        OrderCommand buy = place(ALICE, Side.BUY, 9_000, 40);

        assertThatItSettles(List.of(sell, buy, requestCancel(sell)), new BatchOutcome(3, 1, 0, 0));

        assertThat(orders()).containsExactly(sell.orderId() + " CANCELLED 40 1", buy.orderId() + " FILLED 40 2");
        assertThat(processedEvents()).containsExactly(
                sell.eventId() + " 1", buy.eventId() + " 2", "CANCEL:" + sell.orderId() + " 3");
        assertThat(movements()).containsExactly("RELEASE:" + sell.orderId(), "TRADE:0:2:1");
        assertThat(balances()).contains("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 60 0", "8 IDR 360000 0");
    }

    /** Kafka has them again when the service died before the acknowledgment. New ones have come behind them since. */
    @Test
    void should_settle_only_the_new_commands_when_processed_ones_come_with_them() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        OrderCommand firstBuy = place(ALICE, Side.BUY, 9_000, 40);
        assertThatItSettles(List.of(sell, firstBuy), new BatchOutcome(2, 1, 0, 0));
        OrderCommand secondBuy = place(ALICE, Side.BUY, 9_000, 30);

        assertThatItSettles(List.of(sell, firstBuy, secondBuy, requestCancel(sell)), new BatchOutcome(2, 1, 2, 0));

        assertThat(processedEvents()).containsExactly(sell.eventId() + " 1", firstBuy.eventId() + " 2",
                secondBuy.eventId() + " 3", "CANCEL:" + sell.orderId() + " 4");
        assertThat(trades()).containsExactly(
                "2 1 " + sell.orderId() + " " + firstBuy.orderId() + " 9000 40",
                "3 1 " + sell.orderId() + " " + secondBuy.orderId() + " 9000 30");
        assertThat(balances()).contains("7 ALFA 70 0", "7 IDR 370000 0", "8 ALFA 30 0", "8 IDR 630000 0");
    }

    /** Alice pays 40 x 9,000 and 30 x 9,000. The rest of her two holds of 364,000 and 276,000 comes back. */
    @Test
    void should_add_up_all_changes_of_an_account_when_two_of_its_orders_are_in_one_batch() {
        OrderCommand sell = place(BOB, Side.SELL, 9_000, 100);
        OrderCommand firstBuy = place(ALICE, Side.BUY, 9_100, 40);
        OrderCommand secondBuy = place(ALICE, Side.BUY, 9_200, 30);

        assertThatItSettles(List.of(sell, firstBuy, secondBuy), new BatchOutcome(3, 2, 0, 0));

        assertThat(movements()).containsExactly("TRADE:0:2:1", "TRADE:0:3:1");
        assertThat(balances()).contains("7 ALFA 70 0", "7 IDR 370000 0", "8 ALFA 0 30", "8 IDR 630000 0");
    }

    /**
     * The hold of the last buyer is missing, so only the last of 20 commands is wrong. The sells come again together
     * with the buys, so even the old book would give the right trades here. Only the new epoch shows that the engine
     * was dropped. RunEngineIT has a batch that the old book would settle wrongly.
     */
    @Test
    void should_store_all_twenty_commands_at_the_next_try_when_the_last_one_has_failed() {
        List<OrderCommand> batch = tenSellsAndTenBuys();
        jdbc.update("UPDATE balance SET held = 0 WHERE account_id = 9");
        List<String> before = balances();

        assertThatThrownBy(() -> runEngine.execute(0, batch)).isInstanceOf(InsufficientFundsException.class);

        assertThatNothingIsStored();
        assertThat(balances()).isEqualTo(before);

        jdbc.update("UPDATE balance SET held = ? WHERE account_id = 9", CASH_OF_CAROL);
        assertThatItSettles(batch, new BatchOutcome(20, 10, 0, 0));

        assertThat(partition()).isEqualTo("epoch 2, last number 20");
        assertThatAllTwentyAreStored(batch);
    }

    /** The commit is there, but Kafka does not know it. So the same 20 commands come again. */
    @Test
    void should_change_nothing_when_all_twenty_commands_come_again() {
        List<OrderCommand> batch = tenSellsAndTenBuys();
        assertThatItSettles(batch, new BatchOutcome(20, 10, 0, 0));

        assertThatItSettles(batch, new BatchOutcome(0, 0, 20, 0));

        assertThat(partition()).isEqualTo("epoch 1, last number 20");
        assertThatAllTwentyAreStored(batch);
    }

    /** The book of the old engine does not know the sells 6 to 10, because another service has settled them. */
    @Test
    void should_refuse_all_twenty_commands_when_another_engine_has_taken_the_partition() {
        List<OrderCommand> batch = tenSellsAndTenBuys();
        assertThatItSettles(batch.subList(0, 5), new BatchOutcome(5, 0, 0, 0));
        startService().execute(0, batch.subList(5, 10));

        assertThatThrownBy(() -> runEngine.execute(0, batch)).isInstanceOf(PartitionFencedException.class);

        assertThat(partition()).isEqualTo("epoch 2, last number 10");
        assertThat(processedEvents()).hasSize(10);
        assertThat(movements()).isEmpty();

        assertThatItSettles(batch, new BatchOutcome(10, 10, 10, 0));

        assertThat(partition()).isEqualTo("epoch 3, last number 20");
        assertThatAllTwentyAreStored(batch);
    }

    /** The load test measures the wait of each order with these two times. */
    @Test
    void should_keep_the_times_of_each_order_when_they_share_a_batch() {
        OrderCommand maker = placeAt("09:00:00.000001", BOB, Side.SELL, 10);
        settleAt("09:00:01", maker);
        OrderCommand sell = placeAt("09:00:02.000002", BOB, Side.SELL, 20);
        OrderCommand buy = placeAt("09:00:03.000003", ALICE, Side.BUY, 30);

        settleAt("09:00:04.000004", sell, buy);

        assertThat(rows("id, status, accepted_at AT TIME ZONE 'UTC', processed_at AT TIME ZONE 'UTC'",
                "orders ORDER BY id")).containsExactly(
                maker.orderId() + " FILLED 2026-12-25 09:00:00.000001 2026-12-25 09:00:01",
                sell.orderId() + " FILLED 2026-12-25 09:00:02.000002 2026-12-25 09:00:04.000004",
                buy.orderId() + " FILLED 2026-12-25 09:00:03.000003 2026-12-25 09:00:04.000004");
        assertThat(rows("executed_at AT TIME ZONE 'UTC'", "trade"))
                .containsExactly("2026-12-25 09:00:04.000004", "2026-12-25 09:00:04.000004");
    }

    /** All for 10 shares at 9,000. Bob sells ten times, Alice buys nine times, and the last buy is from Carol. */
    private List<OrderCommand> tenSellsAndTenBuys() {
        List<OrderCommand> commands = new ArrayList<>();
        IntStream.range(0, 10).forEach(i -> commands.add(place(BOB, Side.SELL, 9_000, 10)));
        IntStream.range(0, 9).forEach(i -> commands.add(place(ALICE, Side.BUY, 9_000, 10)));
        commands.add(place(CAROL, Side.BUY, 9_000, 10));
        return commands;
    }

    /** The oldest sell meets the oldest buy. The numbers 1 to 10 are the sells, so the first buy has the number 11. */
    private void assertThatAllTwentyAreStored(List<OrderCommand> batch) {
        assertThat(processedEvents()).containsExactlyElementsOf(IntStream.range(0, 20)
                .mapToObj(i -> batch.get(i).eventId() + " " + (i + 1)).toList());
        assertThat(orders()).containsExactlyElementsOf(IntStream.range(0, 20)
                .mapToObj(i -> batch.get(i).orderId() + " FILLED 10 " + (i + 1)).toList());
        assertThat(trades()).containsExactlyElementsOf(IntStream.range(0, 10).mapToObj(i -> "%d 1 %d %d 9000 10"
                .formatted(11 + i, batch.get(i).orderId(), batch.get(10 + i).orderId())).toList());
        assertThat(movements()).hasSize(10);
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1090000 0",
                "7 ALFA 90 0", "7 IDR 190000 0",
                "8 ALFA 0 0", "8 IDR 900000 0",
                "9 ALFA 10 0", "9 IDR 0 0");
    }

    private void assertThatNothingIsStored() {
        assertThat(partition()).isEqualTo("epoch 1, last number 0");
        assertThat(Stream.of(processedEvents(), trades(), movements())).allSatisfy(rows -> assertThat(rows).isEmpty());
        assertThat(orders()).hasSize(20).allMatch(order -> order.endsWith(" ACCEPTED 0"));
    }

    private void assertThatItSettles(List<OrderCommand> batch, BatchOutcome expected) {
        assertThatCode(() -> assertThat(runEngine.execute(0, batch)).isEqualTo(expected)).doesNotThrowAnyException();
    }

    private RunEngineService startService() {
        return new RunEngineService(claimPartition, settleBatch, clock);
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

    private OrderCommand placeAt(String time, long accountId, Side side, long quantity) {
        clock.set(Instant.parse("2026-12-25T" + time + "Z"));
        return place(accountId, side, 9_000, quantity);
    }

    private void settleAt(String time, OrderCommand... commands) {
        clock.set(Instant.parse("2026-12-25T" + time + "Z"));
        runEngine.execute(0, List.of(commands));
    }

    private String partition() {
        return rows("format('epoch %s, last number %s', epoch, last_seq)", "engine_partition WHERE partition_id = 0")
                .get(0);
    }

    private List<String> processedEvents() {
        return rows("event_id, seq", "processed_event ORDER BY seq");
    }

    private List<String> orders() {
        return rows("id, status, filled_quantity, engine_seq", "orders ORDER BY id");
    }

    private List<String> trades() {
        return rows("seq, fill_no, maker_order_id, taker_order_id, price, quantity", "trade ORDER BY seq, fill_no");
    }

    /** The holds are from TX-1. */
    private List<String> movements() {
        return rows("ref", "ledger_txn WHERE kind IN ('TRADE', 'RELEASE') ORDER BY ref");
    }

    private List<String> balances() {
        return rows("account_id, asset, available, held", "balance ORDER BY account_id, asset");
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
