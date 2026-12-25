package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.util.Optional;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** The sequence numbers do not follow the order ids. So a test sees when the book mixes them up. */
class OrderBookTest {

    private final OrderBook book = new OrderBook();

    @Nested
    class Best {

        @Test
        void should_return_highest_buy_first() {
            book.rest(order(12, Side.BUY, 9_000, 1));
            book.rest(order(11, Side.BUY, 9_100, 3));
            book.rest(order(13, Side.BUY, 8_900, 2));

            assertThat(bestId(Side.BUY)).contains(11L);
        }

        @Test
        void should_return_lowest_sell_first() {
            book.rest(order(12, Side.SELL, 9_000, 1));
            book.rest(order(11, Side.SELL, 8_900, 3));
            book.rest(order(13, Side.SELL, 9_100, 2));

            assertThat(bestId(Side.SELL)).contains(11L);
        }

        @Test
        void should_return_nothing_when_side_is_empty() {
            book.rest(order(11, Side.BUY, 9_000, 1));

            assertThat(bestId(Side.SELL)).isEmpty();
        }
    }

    private Optional<Long> bestId(Side side) {
        return book.best(side).map(RestingOrder::orderId);
    }

    private static RestingOrder order(long orderId, Side side, long limitPrice, long seq) {
        return new RestingOrder(orderId, new OrderTerms(7, "ALFA", side, limitPrice, 100), 0, seq);
    }
}
