package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.ALICE;
import static dev.miniexchange.domain.matching.EngineCommands.BOB;
import static dev.miniexchange.domain.matching.EngineCommands.buy;
import static dev.miniexchange.domain.matching.EngineCommands.cancel;
import static dev.miniexchange.domain.matching.EngineCommands.place;
import static dev.miniexchange.domain.matching.EngineCommands.sell;
import static org.assertj.core.api.Assertions.assertThat;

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

/** No trade with oneself, cancels, and the restore. {@link MatchingEnginePlaceTest} has the other matching rules. */
class MatchingEngineTest {

    private final MatchingEngine engine = MatchingEngine.restore(3, List.of());

    @Nested
    class Cancel {

        @Test
        void should_release_open_rest_when_order_is_live() {
            engine.apply(List.of(buy(12, 9_100, 100), sell(11, 9_000, 40)), 41);

            EngineResult result = engine.apply(List.of(cancel(12)), 43);

            assertThat(result.postings()).containsExactly(release(12, ALICE, "IDR", 546_000));
        }

        @Test
        void should_keep_number_and_fills_of_the_order_when_it_is_cancelled() {
            engine.apply(List.of(buy(12, 9_100, 100), sell(11, 9_000, 40)), 41);

            EngineResult result = engine.apply(List.of(cancel(12)), 43);

            assertThat(result.orderChanges()).containsExactly(new OrderChange(12, OrderStatus.CANCELLED, 40, 41));
        }

        @Test
        void should_trade_with_the_next_order_when_the_best_one_was_cancelled() {
            engine.apply(List.of(sell(12, 9_000, 100), sell(11, 9_050, 100), cancel(12)), 41);

            EngineResult result = engine.apply(List.of(buy(13, 9_100, 100)), 44);

            assertThat(result.trades()).containsExactly(new Trade(3, 44, 1, "IOTA", 11, 13, 9_050, 100));
        }

        @Test
        void should_release_shares_of_its_own_symbol_when_restored_sell_is_cancelled() {
            MatchingEngine restored = MatchingEngine.restore(3, List.of(
                    new LiveOrder(11, new OrderTerms(BOB, "IOTA", Side.SELL, 9_000, 100), 0, 15),
                    new LiveOrder(12, new OrderTerms(BOB, "KAPA", Side.SELL, 8_000, 100), 30, 17)));

            EngineResult result = restored.apply(List.of(cancel(12)), 41);

            assertThat(result.orderChanges()).containsExactly(new OrderChange(12, OrderStatus.CANCELLED, 30, 17));
            assertThat(result.postings()).containsExactly(release(12, BOB, "KAPA", 70));
        }

        @Test
        void should_return_one_change_when_order_is_placed_and_cancelled_in_a_batch() {
            EngineResult result = engine.apply(List.of(buy(12, 9_000, 100), cancel(12)), 41);

            assertThat(result.orderChanges()).containsExactly(new OrderChange(12, OrderStatus.CANCELLED, 0, 41));
        }

        @Test
        void should_change_nothing_when_order_is_final() {
            engine.apply(List.of(sell(12, 9_000, 100), buy(11, 9_000, 100), buy(13, 8_900, 100), cancel(13)), 41);

            EngineResult result = engine.apply(List.of(cancel(12), cancel(11), cancel(13)), 45);

            assertThat(result.orderChanges()).isEmpty();
            assertThat(result.trades()).isEmpty();
            assertThat(result.postings()).isEmpty();
        }

        @Test
        void should_use_a_sequence_number_when_nothing_changes() {
            engine.apply(List.of(buy(12, 9_000, 100), cancel(12)), 41);

            EngineResult result = engine.apply(List.of(cancel(12), buy(11, 9_000, 100)), 43);

            assertThat(result.orderChanges()).containsExactly(new OrderChange(11, OrderStatus.OPEN, 0, 44));
        }
    }

    @Nested
    class SelfTrade {

        @Test
        void should_cancel_rest_of_taker_when_best_maker_is_same_account() {
            engine.apply(List.of(sellOfAlice(12, 9_000, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_100, 70)), 42);

            assertThat(result.trades()).isEmpty();
            assertThat(result.orderChanges()).containsExactly(new OrderChange(11, OrderStatus.CANCELLED, 0, 42));
            assertThat(result.postings()).containsExactly(release(11, ALICE, "IDR", 637_000));
        }

        @Test
        void should_stop_when_another_account_waits_behind_the_own_order() {
            engine.apply(List.of(sellOfAlice(12, 9_000, 100), sell(11, 9_000, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(13, 9_100, 70)), 43);

            assertThat(result.trades()).isEmpty();
            assertThat(result.orderChanges()).containsExactly(new OrderChange(13, OrderStatus.CANCELLED, 0, 43));
        }

        @Test
        void should_keep_earlier_trades_when_taker_stops() {
            engine.apply(List.of(sell(12, 9_000, 40), sellOfAlice(11, 9_050, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(13, 9_100, 100)), 43);

            assertThat(result.trades()).containsExactly(new Trade(3, 43, 1, "IOTA", 12, 13, 9_000, 40));
            assertThat(result.orderChanges()).containsExactly(
                    new OrderChange(12, OrderStatus.FILLED, 40, 41),
                    new OrderChange(13, OrderStatus.CANCELLED, 40, 43));
        }

        /** The taker set aside 9,100 x 100 = 910,000. The trade takes 364,000 of it, the release 546,000. */
        @Test
        void should_leave_nothing_on_hold_when_taker_stops_after_a_trade() {
            engine.apply(List.of(sell(12, 9_000, 40), sellOfAlice(11, 9_050, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(13, 9_100, 100)), 43);

            assertThat(result.postings()).flatExtracting(Posting::lines)
                    .filteredOn(line -> line.accountId() == ALICE && line.asset().equals("IDR"))
                    .containsExactly(
                            new PostingLine(ALICE, "IDR", Bucket.HELD, -364_000),
                            new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 4_000),
                            new PostingLine(ALICE, "IDR", Bucket.HELD, -546_000),
                            new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 546_000));
        }

        @Test
        void should_release_shares_when_the_stopped_taker_sells() {
            engine.apply(List.of(buy(12, 9_100, 40),
                    place(11, new OrderTerms(BOB, "IOTA", Side.BUY, 9_050, 100))), 41);

            EngineResult result = engine.apply(List.of(sell(13, 9_000, 100)), 43);

            assertThat(result.orderChanges()).contains(new OrderChange(13, OrderStatus.CANCELLED, 40, 43));
            assertThat(result.postings()).hasSize(2).endsWith(release(13, BOB, "IOTA", 60));
        }

        @Test
        void should_leave_maker_untouched() {
            engine.apply(List.of(sellOfAlice(12, 9_000, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_000, 30)), 42);

            assertThat(result.orderChanges()).extracting(OrderChange::orderId).doesNotContain(12L);
            assertThat(engine.apply(List.of(place(13, new OrderTerms(BOB, "IOTA", Side.BUY, 9_000, 100))), 43).trades())
                    .containsExactly(new Trade(3, 43, 1, "IOTA", 12, 13, 9_000, 100));
        }

        @Test
        void should_not_rest_the_taker_when_it_stopped() {
            engine.apply(List.of(sellOfAlice(12, 9_000, 100), buy(11, 9_100, 100)), 41);

            assertThat(engine.apply(List.of(sell(13, 8_900, 100)), 43).trades()).isEmpty();
        }

        @Test
        void should_fill_the_taker_when_it_is_full_before_its_own_order() {
            engine.apply(List.of(sell(12, 9_000, 40), sellOfAlice(11, 9_050, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(13, 9_100, 40)), 43);

            assertThat(result.orderChanges()).contains(new OrderChange(13, OrderStatus.FILLED, 40, 43));
            assertThat(result.postings()).extracting(Posting::kind).containsExactly(PostingKind.TRADE);
        }

        @Test
        void should_rest_when_own_order_does_not_match() {
            engine.apply(List.of(sellOfAlice(12, 9_101, 100)), 41);

            EngineResult result = engine.apply(List.of(buy(11, 9_100, 100)), 42);

            assertThat(result.orderChanges()).containsExactly(new OrderChange(11, OrderStatus.OPEN, 0, 42));
        }
    }

    @Nested
    class Restore {

        @Test
        void should_continue_the_same_way_when_restored_from_live_orders() {
            engine.apply(List.of(sell(15, 9_000, 100), buy(14, 9_000, 30), sellOfAlice(13, 9_000, 50),
                    place(12, new OrderTerms(ALICE, "KAPA", Side.BUY, 8_000, 100)),
                    buy(11, 8_900, 100), cancel(11)), 41);
            MatchingEngine restored = MatchingEngine.restore(3, List.of(
                    new LiveOrder(15, new OrderTerms(BOB, "IOTA", Side.SELL, 9_000, 100), 30, 41),
                    new LiveOrder(13, new OrderTerms(ALICE, "IOTA", Side.SELL, 9_000, 50), 0, 43),
                    new LiveOrder(12, new OrderTerms(ALICE, "KAPA", Side.BUY, 8_000, 100), 0, 44)));
            List<OrderCommand> next = List.of(buy(16, 9_050, 100), cancel(12), cancel(11),
                    place(17, new OrderTerms(BOB, "IOTA", Side.BUY, 9_000, 20)));

            EngineResult result = restored.apply(next, 47);

            assertThat(result.orderChanges()).containsExactly(
                    new OrderChange(15, OrderStatus.FILLED, 100, 41),
                    new OrderChange(16, OrderStatus.CANCELLED, 70, 47),
                    new OrderChange(12, OrderStatus.CANCELLED, 0, 44),
                    new OrderChange(13, OrderStatus.PARTIALLY_FILLED, 20, 43),
                    new OrderChange(17, OrderStatus.FILLED, 20, 50));
            assertThat(result).isEqualTo(engine.apply(next, 47));
        }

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

    private static OrderCommand sellOfAlice(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(ALICE, "IOTA", Side.SELL, limitPrice, quantity));
    }

    private static Posting release(long orderId, long accountId, String asset, long amount) {
        return new Posting(PostingKind.RELEASE, "RELEASE:" + orderId, List.of(
                new PostingLine(accountId, asset, Bucket.HELD, -amount),
                new PostingLine(accountId, asset, Bucket.AVAILABLE, amount)));
    }
}
