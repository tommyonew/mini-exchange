package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.replay.ReplayCheck.Difference;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The replay must find every trade and every order that is not what the engine makes of the commands. */
class ReplayCheckIT extends ReplayCheckSetup {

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
        void should_report_a_difference_when_a_trade_has_another_maker() {
            change("UPDATE trade SET maker_order_id = ? WHERE seq = 5", filledBuy);

            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", filledBuy, sellBelowTheBuy, 40)));
        }

        @Test
        void should_report_a_difference_when_a_trade_has_another_taker() {
            change("UPDATE trade SET taker_order_id = ? WHERE seq = 5", cancelledSell);

            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", partlyFilledBuy, cancelledSell, 40)));
        }

        @Test
        void should_report_a_difference_when_a_trade_has_another_quantity() {
            change("UPDATE trade SET quantity = 39 WHERE seq = 5");

            assertThat(replay.replay()).containsExactly(new Difference("trade 0:5:1", tradeOf40Shares(),
                    trade("partitionId=0, seq=5, fillNo=1", partlyFilledBuy, sellBelowTheBuy, 39)));
        }

        @Test
        void should_report_a_difference_when_a_trade_has_another_symbol() {
            change("UPDATE trade SET symbol = 'BETA' WHERE seq = 5");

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
}
