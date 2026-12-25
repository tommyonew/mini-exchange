package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.PostingKind;
import dev.miniexchange.domain.ledger.PostingLine;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Alice always buys and Bob always sells, so rule M6 never applies here. The sequence numbers do not follow the order
 * ids, so a test sees when the engine mixes them up.
 */
class MatchingEngineTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;

    private final MatchingEngine engine = MatchingEngine.restore(3, List.of());

    @Nested
    class Place {

        @Test
        void should_number_commands_from_first_seq() {
            EngineResult result = engine.apply(
                    List.of(buy(13, 8_900, 100), buy(11, 8_800, 100), sell(12, 9_100, 100)), 41);

            assertThat(result.orderChanges()).containsExactly(
                    new OrderChange(13, OrderStatus.OPEN, 0, 41),
                    new OrderChange(11, OrderStatus.OPEN, 0, 42),
                    new OrderChange(12, OrderStatus.OPEN, 0, 43));
        }

        @Test
        void should_rest_when_nothing_matches() {
            EngineResult result = engine.apply(List.of(buy(12, 9_000, 100), sell(11, 9_001, 100)), 41);

            assertThat(result.trades()).isEmpty();
            assertThat(result.postings()).isEmpty();
            assertThat(engine.apply(List.of(sell(14, 9_000, 100)), 43).trades())
                    .containsExactly(new Trade(3, 43, 1, "IOTA", 12, 14, 9_000, 100));
            assertThat(engine.apply(List.of(buy(13, 9_001, 100)), 44).trades())
                    .containsExactly(new Trade(3, 44, 1, "IOTA", 11, 13, 9_001, 100));
        }

        @Test
        void should_trade_at_maker_price_when_prices_cross() {
            engine.apply(List.of(sell(12, 9_000, 100)), 41);
            List<Trade> sellerWaits = engine.apply(List.of(buy(11, 9_100, 100)), 42).trades();
            engine.apply(List.of(buy(14, 9_100, 100)), 43);
            List<Trade> buyerWaits = engine.apply(List.of(sell(13, 9_000, 100)), 44).trades();

            assertThat(sellerWaits).containsExactly(new Trade(3, 42, 1, "IOTA", 12, 11, 9_000, 100));
            assertThat(buyerWaits).containsExactly(new Trade(3, 44, 1, "IOTA", 14, 13, 9_100, 100));
        }

        @Test
        void should_fill_both_when_quantities_are_equal() {
            engine.apply(List.of(sell(12, 9_000, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_100, 100)), 42);

            assertThat(result.orderChanges()).extracting(OrderChange::orderId, OrderChange::status,
                    OrderChange::filledQuantity).containsExactlyInAnyOrder(
                    tuple(12L, OrderStatus.FILLED, 100L), tuple(11L, OrderStatus.FILLED, 100L));
            assertThat(engine.apply(List.of(sell(13, 9_050, 100), buy(14, 9_000, 100)), 43).trades())
                    .as("trades of later orders that would meet a full order").isEmpty();
        }

        @Test
        void should_rest_the_remainder_when_maker_is_smaller() {
            engine.apply(List.of(sell(12, 9_000, 40)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_100, 100)), 42);

            assertThat(result.trades()).containsExactly(new Trade(3, 42, 1, "IOTA", 12, 11, 9_000, 40));
            assertThat(result.orderChanges()).containsExactlyInAnyOrder(
                    new OrderChange(12, OrderStatus.FILLED, 40, 41),
                    new OrderChange(11, OrderStatus.PARTIALLY_FILLED, 40, 42));
            assertThat(engine.apply(List.of(sell(13, 9_100, 60)), 43).orderChanges()).containsExactlyInAnyOrder(
                    new OrderChange(11, OrderStatus.FILLED, 100, 42),
                    new OrderChange(13, OrderStatus.FILLED, 60, 43));
        }

        @Test
        void should_leave_the_rest_of_the_maker_in_the_book_when_taker_is_smaller() {
            engine.apply(List.of(buy(12, 9_100, 100)), 41);

            EngineResult result = engine.apply(List.of(sell(11, 9_000, 40)), 42);

            assertThat(result.trades()).containsExactly(new Trade(3, 42, 1, "IOTA", 12, 11, 9_100, 40));
            assertThat(result.orderChanges()).containsExactlyInAnyOrder(
                    new OrderChange(12, OrderStatus.PARTIALLY_FILLED, 40, 41),
                    new OrderChange(11, OrderStatus.FILLED, 40, 42));
            assertThat(engine.apply(List.of(sell(13, 9_100, 100)), 43).trades())
                    .containsExactly(new Trade(3, 43, 1, "IOTA", 12, 13, 9_100, 60));
        }

        @Test
        void should_take_makers_in_price_then_time_order_when_taker_is_large() {
            engine.apply(List.of(sell(14, 9_050, 10), sell(13, 9_000, 20), sell(12, 9_050, 30),
                    sell(11, 9_101, 40)), 41);

            EngineResult result = engine.apply(List.of(buy(15, 9_100, 100)), 45);

            assertThat(result.trades()).extracting(Trade::makerOrderId, Trade::price, Trade::quantity)
                    .containsExactly(tuple(13L, 9_000L, 20L), tuple(14L, 9_050L, 10L), tuple(12L, 9_050L, 30L));
            assertThat(result.orderChanges()).contains(new OrderChange(15, OrderStatus.PARTIALLY_FILLED, 60, 45));
        }

        @Test
        void should_number_fills_from_one() {
            engine.apply(List.of(sell(13, 9_000, 10), sell(12, 9_000, 10), sell(11, 9_000, 10)), 41);

            EngineResult result = engine.apply(List.of(buy(15, 9_000, 20), buy(14, 9_000, 10)), 44);

            assertThat(result.trades()).extracting(Trade::seq, Trade::fillNo)
                    .containsExactly(tuple(44L, 1), tuple(44L, 2), tuple(45L, 1));
            assertThat(result.postings()).extracting(Posting::ref)
                    .containsExactly("TRADE:3:44:1", "TRADE:3:44:2", "TRADE:3:45:1");
        }

        @Test
        void should_keep_the_number_of_the_maker_when_it_trades() {
            engine.apply(List.of(sell(12, 9_000, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_100, 100)), 57);

            assertThat(result.orderChanges()).extracting(OrderChange::orderId, OrderChange::seq)
                    .containsExactlyInAnyOrder(tuple(12L, 41L), tuple(11L, 57L));
        }

        @Test
        void should_keep_symbols_apart() {
            engine.apply(List.of(
                    place(12, new OrderTerms(BOB, "KAPA", Side.SELL, 8_000, 100)), sell(11, 9_000, 100)), 41);

            List<Trade> trades = engine.apply(List.of(buy(13, 9_000, 100),
                    place(14, new OrderTerms(ALICE, "KAPA", Side.BUY, 9_000, 100))), 43).trades();

            assertThat(trades).containsExactly(
                    new Trade(3, 43, 1, "IOTA", 11, 13, 9_000, 100),
                    new Trade(3, 44, 1, "KAPA", 12, 14, 8_000, 100));
        }

        @Test
        void should_return_one_change_when_order_is_touched_twice_in_a_batch() {
            EngineResult result = engine.apply(
                    List.of(sell(13, 9_000, 100), buy(12, 9_000, 30), buy(11, 9_000, 40)), 41);

            assertThat(result.trades()).hasSize(2);
            assertThat(result.orderChanges()).containsExactly(
                    new OrderChange(13, OrderStatus.PARTIALLY_FILLED, 70, 41),
                    new OrderChange(12, OrderStatus.FILLED, 30, 42),
                    new OrderChange(11, OrderStatus.FILLED, 40, 43));
        }

        @Test
        void should_give_trade_and_postings_of_the_example_when_alice_buys_from_bob() {
            MatchingEngine partitionZero = MatchingEngine.restore(0, List.of());
            partitionZero.apply(List.of(place(1, new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100))), 1);

            EngineResult result = partitionZero.apply(
                    List.of(place(2, new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, 100))), 2);

            assertThat(result.trades()).containsExactly(new Trade(0, 2, 1, "ALFA", 1, 2, 9_000, 100));
            assertThat(result.postings()).containsExactly(new Posting(PostingKind.TRADE, "TRADE:0:2:1", List.of(
                    new PostingLine(ALICE, "IDR", Bucket.HELD, -910_000),
                    new PostingLine(BOB, "IDR", Bucket.AVAILABLE, 900_000),
                    new PostingLine(BOB, "ALFA", Bucket.HELD, -100),
                    new PostingLine(ALICE, "ALFA", Bucket.AVAILABLE, 100),
                    new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 10_000))));
        }

        @Test
        void should_give_no_cash_back_when_buyer_is_maker() {
            engine.apply(List.of(buy(12, 9_100, 100)), 41);

            EngineResult result = engine.apply(List.of(sell(11, 9_000, 100)), 42);

            assertThat(result.postings()).containsExactly(new Posting(PostingKind.TRADE, "TRADE:3:42:1", List.of(
                    new PostingLine(ALICE, "IDR", Bucket.HELD, -910_000),
                    new PostingLine(BOB, "IDR", Bucket.AVAILABLE, 910_000),
                    new PostingLine(BOB, "IOTA", Bucket.HELD, -100),
                    new PostingLine(ALICE, "IOTA", Bucket.AVAILABLE, 100))));
        }
    }

    @Nested
    class Restore {

        @Test
        void should_keep_place_and_fills_when_order_is_restored() {
            MatchingEngine restored = MatchingEngine.restore(3, List.of(
                    new LiveOrder(13, new OrderTerms(BOB, "KAPA", Side.SELL, 8_000, 100), 0, 15),
                    new LiveOrder(12, new OrderTerms(BOB, "IOTA", Side.SELL, 9_000, 100), 40, 17),
                    new LiveOrder(11, new OrderTerms(BOB, "IOTA", Side.SELL, 9_000, 100), 0, 19)));

            EngineResult result = restored.apply(List.of(buy(14, 9_000, 90)), 41);

            assertThat(result.trades()).containsExactly(
                    new Trade(3, 41, 1, "IOTA", 12, 14, 9_000, 60),
                    new Trade(3, 41, 2, "IOTA", 11, 14, 9_000, 30));
            assertThat(result.orderChanges()).containsExactlyInAnyOrder(
                    new OrderChange(12, OrderStatus.FILLED, 100, 17),
                    new OrderChange(11, OrderStatus.PARTIALLY_FILLED, 30, 19),
                    new OrderChange(14, OrderStatus.FILLED, 90, 41));
        }
    }

    private static OrderCommand buy(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(ALICE, "IOTA", Side.BUY, limitPrice, quantity));
    }

    private static OrderCommand sell(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(BOB, "IOTA", Side.SELL, limitPrice, quantity));
    }

    private static OrderCommand place(long orderId, OrderTerms terms) {
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms);
    }
}
