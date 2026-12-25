package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.BOB;
import static dev.miniexchange.domain.matching.EngineCommands.buy;
import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Rules M6 and M7 of section 3.2, and the restore. {@link MatchingEnginePlaceTest} has rules M1 to M5. */
class MatchingEngineTest {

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
