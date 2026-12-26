package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.proof.replay.ReplayCheck.Difference;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The replay itself is tested here: each test plants one error in correct data and expects exactly its differences.
 * Every change is committed, because the replay reads in its own transaction. The next test empties the tables.
 */
class ReplayCheckIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private TransactionTemplate transaction;

    private RunEngineUseCase engine;
    private ReplayCheck replay;
    private long filledSell;
    private long filledBuy;
    private long partlyFilledBuy;
    private long sellBelowTheBuy;
    private long cancelledSell;
    private long waitingBuy;

    /**
     * ALFA belongs to partition 0. Its commands get the numbers 1 to 7, and the last order still waits. Number 3 is a
     * cancel that comes too late, so it changes nothing.
     */
    @BeforeEach
    void tradeWithTheUseCases() {
        engine = new RunEngineService(claimPartition, settleBatch, clock);
        replay = new ReplayCheck(jdbc.getDataSource());
        steps.deposit(ALICE, "IDR", 2_000_000);
        steps.deposit(BOB, "ALFA", 300);
        filledSell = place(BOB, Side.SELL, 9_000, 100);
        filledBuy = place(ALICE, Side.BUY, 9_100, 100);
        steps.requestCancel(filledSell);
        partlyFilledBuy = place(ALICE, Side.BUY, 8_000, 100);
        sellBelowTheBuy = place(BOB, Side.SELL, 7_900, 40);
        cancelledSell = place(BOB, Side.SELL, 9_500, 50);
        steps.requestCancel(cancelledSell);
        settleTheCommandsOfTheOutbox();
        waitingBuy = place(ALICE, Side.BUY, 8_000, 5);

        assertThat(rows("event_id, partition_id, seq", "processed_event ORDER BY seq")).containsExactly(
                "PLACE:" + filledSell + " 0 1", "PLACE:" + filledBuy + " 0 2", "CANCEL:" + filledSell + " 0 3",
                "PLACE:" + partlyFilledBuy + " 0 4", "PLACE:" + sellBelowTheBuy + " 0 5",
                "PLACE:" + cancelledSell + " 0 6", "CANCEL:" + cancelledSell + " 0 7");
        assertThat(replay.replay()).as("before the planted error").isEmpty();
    }

    /** Trade 0:5:1 has 40 shares for 8,000. */
    @Nested
    class Trades {

        @Test
        void should_report_a_difference_when_a_trade_is_missing() {
            change("DELETE FROM trade WHERE seq = 5");

            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(), "nothing"));
        }

        @Test
        void should_report_a_difference_when_a_trade_is_extra() {
            change("""
                    INSERT INTO trade (partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price,
                                       quantity, executed_at)
                    VALUES (0, 6, 1, 'ALFA', ?, ?, 8000, 1, now())
                    """, partlyFilledBuy, cancelledSell);

            assertThat(replay.replay()).containsExactly(new Difference("trade 0:6:1", "nothing",
                    trade("partitionId=0, seq=6, fillNo=1", partlyFilledBuy, cancelledSell, 1)));
        }

        @Test
        void should_report_a_difference_when_a_trade_has_another_maker_taker_quantity_or_symbol() {
            change("UPDATE trade SET maker_order_id = ? WHERE seq = 5", filledBuy);
            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", filledBuy, sellBelowTheBuy, 40)));

            change("UPDATE trade SET maker_order_id = ?, taker_order_id = ? WHERE seq = 5", partlyFilledBuy,
                    cancelledSell);
            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", partlyFilledBuy, cancelledSell, 40)));

            change("UPDATE trade SET taker_order_id = ?, quantity = 39 WHERE seq = 5", sellBelowTheBuy);
            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", partlyFilledBuy, sellBelowTheBuy, 39)));

            change("UPDATE trade SET quantity = 40, symbol = 'BETA' WHERE seq = 5");
            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    tradeOf40Shares().replace("ALFA", "BETA")));
        }

        @ParameterizedTest
        @CsvSource(delimiter = '|', value = {
            "partition_id = 1 | trade 1:5:1 | partitionId=1, seq=5, fillNo=1",
            "seq = 6          | trade 0:6:1 | partitionId=0, seq=6, fillNo=1",
            "fill_no = 2      | trade 0:5:2 | partitionId=0, seq=5, fillNo=2"})
        void should_report_two_differences_when_a_trade_has_another_key(String wrongKey, String subject, String key) {
            change("UPDATE trade SET " + wrongKey + " WHERE seq = 5");

            assertThat(replay.replay()).containsExactly(
                    new Difference("trade 0:5:1", tradeOf40Shares(), "nothing"),
                    new Difference(subject, "nothing", trade(key, partlyFilledBuy, sellBelowTheBuy, 40)));
        }

        private String tradeOf40Shares() {
            return trade("partitionId=0, seq=5, fillNo=1", partlyFilledBuy, sellBelowTheBuy, 40);
        }

        private String trade(String key, long maker, long taker, long quantity) {
            return "Trade[%s, symbol=ALFA, makerOrderId=%d, takerOrderId=%d, price=8000, quantity=%d]"
                    .formatted(key, maker, taker, quantity);
        }
    }

    /** The replay knows an order from its last change. An order without a processed command is still ACCEPTED. */
    @Nested
    class Orders {

        @ParameterizedTest
        @CsvSource(delimiter = '|', value = {
            "status = 'CANCELLED'                 | status=CANCELLED, filledQuantity=40, seq=4",
            "filled_quantity = 39                 | status=PARTIALLY_FILLED, filledQuantity=39, seq=4",
            "engine_seq = 8                       | status=PARTIALLY_FILLED, filledQuantity=40, seq=8",
            "status = 'OPEN', filled_quantity = 0 | status=OPEN, filledQuantity=0, seq=4"})
        void should_report_a_difference_when_an_order_has_another_state(String wrongState, String stored) {
            change("UPDATE orders SET " + wrongState + " WHERE id = ?", partlyFilledBuy);

            assertThat(replay.replay()).containsExactly(difference(partlyFilledBuy,
                    "status=PARTIALLY_FILLED, filledQuantity=40, seq=4", stored));
        }

        @Test
        void should_report_a_difference_when_a_processed_order_still_waits_in_the_database() {
            change("UPDATE orders SET status = 'ACCEPTED', filled_quantity = 0, engine_seq = NULL WHERE id = ?",
                    filledBuy);

            assertThat(replay.replay()).containsExactly(difference(filledBuy,
                    "status=FILLED, filledQuantity=100, seq=2", "status=ACCEPTED, filledQuantity=0, seq=0"));
        }

        @Test
        void should_report_a_difference_when_an_order_was_never_processed_but_is_open_in_the_database() {
            change("UPDATE orders SET status = 'OPEN', engine_seq = 8 WHERE id = ?", waitingBuy);

            assertThat(replay.replay()).containsExactly(difference(waitingBuy,
                    "status=ACCEPTED, filledQuantity=0, seq=0", "status=OPEN, filledQuantity=0, seq=8"));
        }

        private Difference difference(long orderId, String replayed, String stored) {
            return new Difference("order " + orderId, "OrderChange[orderId=" + orderId + ", " + replayed + "]",
                    "OrderChange[orderId=" + orderId + ", " + stored + "]");
        }
    }

    /** The triggers would refuse most of these errors. */
    private void change(String sql, Object... values) {
        transaction.executeWithoutResult(open -> {
            jdbc.execute("SET LOCAL session_replication_role = replica");
            assertThat(jdbc.update(sql, values)).as("rows changed by %s", sql).isEqualTo(1);
        });
    }

    private long place(long accountId, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, "ALFA", side, limitPrice, quantity))
                .order().orderId();
    }

    /** What the relay and the consumer do. The engine skips the commands that it has processed before. */
    private void settleTheCommandsOfTheOutbox() {
        engine.execute(0, rows("payload", "outbox ORDER BY id").stream().map(codec::read).toList());
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
