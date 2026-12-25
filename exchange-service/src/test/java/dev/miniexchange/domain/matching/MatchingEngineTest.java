package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.ALICE;
import static dev.miniexchange.domain.matching.EngineCommands.BOB;
import static dev.miniexchange.domain.matching.EngineCommands.buy;
import static dev.miniexchange.domain.matching.EngineCommands.cancel;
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

/** Rules M6 and M7 of section 3.2, and the restore. {@link MatchingEnginePlaceTest} has rules M1 to M5. */
class MatchingEngineTest {

    private final MatchingEngine engine = MatchingEngine.restore(3, List.of());

    @Nested
    class Cancel {

        @Test
        void should_release_open_rest_when_order_is_live() {
            engine.apply(List.of(buy(12, 9_100, 100), sell(11, 9_000, 40)), 41);

            EngineResult result = engine.apply(List.of(cancel(12)), 43);

            assertThat(result.postings()).containsExactly(new Posting(PostingKind.RELEASE, "RELEASE:12", List.of(
                    new PostingLine(ALICE, "IDR", Bucket.HELD, -546_000),
                    new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 546_000))));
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
            assertThat(result.postings()).containsExactly(new Posting(PostingKind.RELEASE, "RELEASE:12", List.of(
                    new PostingLine(BOB, "KAPA", Bucket.HELD, -70),
                    new PostingLine(BOB, "KAPA", Bucket.AVAILABLE, 70))));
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
}
