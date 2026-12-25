package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** The sequence numbers do not follow the order ids. So a test sees when the engine mixes them up. */
class MatchingEngineTest {

    private static final long BUYER = 7;
    private static final long SELLER = 8;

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
    }

    private static OrderCommand buy(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(BUYER, "IOTA", Side.BUY, limitPrice, quantity));
    }

    private static OrderCommand sell(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(SELLER, "IOTA", Side.SELL, limitPrice, quantity));
    }

    private static OrderCommand place(long orderId, OrderTerms terms) {
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms);
    }
}
