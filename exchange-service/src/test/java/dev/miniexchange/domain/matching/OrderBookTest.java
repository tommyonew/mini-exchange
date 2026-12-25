package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.util.Optional;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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

        @ParameterizedTest
        @EnumSource(Side.class)
        void should_return_lowest_sequence_first_when_prices_are_equal(Side side) {
            book.rest(order(11, side, 9_000, 2));
            book.rest(order(12, side, 9_000, 1));
            book.rest(order(13, side, 9_000, 3));

            assertThat(bestId(side)).contains(12L);
        }

        @Test
        void should_return_nothing_when_side_is_empty() {
            book.rest(order(11, Side.BUY, 9_000, 1));

            assertThat(bestId(Side.SELL)).isEmpty();
        }
    }

    @Nested
    class Rest {

        @Test
        void should_refuse_order_when_its_id_is_in_the_book() {
            book.rest(order(11, Side.BUY, 9_000, 1));

            assertThatIllegalStateException()
                    .isThrownBy(() -> book.rest(order(11, Side.SELL, 9_100, 2)))
                    .withMessageContaining("11");
        }

        @Test
        void should_refuse_order_when_its_place_in_the_queue_is_taken() {
            book.rest(order(11, Side.BUY, 9_000, 1));

            assertThatIllegalStateException()
                    .isThrownBy(() -> book.rest(order(12, Side.BUY, 9_000, 1)))
                    .withMessageContaining("12");
        }
    }

    @Nested
    class Fill {

        @ParameterizedTest
        @EnumSource(Side.class)
        void should_keep_place_in_queue_when_partly_filled(Side side) {
            RestingOrder first = order(12, side, 9_000, 1);
            book.rest(order(11, side, 9_000, 2));
            book.rest(first);

            book.fill(first, 40);

            assertThat(bestId(side)).contains(12L);
            assertThat(first.filledQuantity()).isEqualTo(40);
            assertThat(first.openQuantity()).isEqualTo(60);
        }

        @Test
        void should_leave_the_book_when_nothing_is_open() {
            RestingOrder first = order(12, Side.BUY, 9_000, 1);
            book.rest(order(11, Side.BUY, 9_000, 2));
            book.rest(first);

            book.fill(first, 100);

            assertThat(bestId(Side.BUY)).contains(11L);
            assertThat(book.remove(12)).isEmpty();
        }

        @Test
        void should_count_earlier_fills_when_order_comes_partly_filled() {
            RestingOrder restored = new RestingOrder(11, new OrderTerms(7, "ALFA", Side.SELL, 9_000, 100), 40, 1);
            book.rest(restored);

            assertThat(restored.openQuantity()).isEqualTo(60);
            book.fill(restored, 60);

            assertThat(restored.filledQuantity()).isEqualTo(100);
            assertThat(bestId(Side.SELL)).isEmpty();
        }
    }

    @Nested
    class Remove {

        @ParameterizedTest
        @EnumSource(Side.class)
        void should_return_the_order_when_it_is_in_the_book(Side side) {
            book.rest(order(11, side, 9_000, 1));

            assertThat(book.remove(11).map(RestingOrder::orderId)).contains(11L);
            assertThat(bestId(side)).isEmpty();
        }

        @ParameterizedTest
        @EnumSource(Side.class)
        void should_leave_the_others_when_order_is_not_the_best(Side side) {
            book.rest(order(11, side, 9_000, 2));
            book.rest(order(12, side, 9_000, 1));
            book.rest(order(13, side, 9_000, 3));

            book.remove(11);

            assertThat(bestId(side)).contains(12L);
            book.remove(12);
            assertThat(bestId(side)).contains(13L);
        }

        @Test
        void should_forget_price_when_last_order_leaves() {
            book.rest(order(11, Side.SELL, 9_000, 2));
            book.rest(order(12, Side.SELL, 9_000, 1));
            book.rest(order(13, Side.SELL, 9_100, 3));

            book.remove(12);
            assertThat(bestId(Side.SELL)).contains(11L);
            book.remove(11);
            assertThat(bestId(Side.SELL)).contains(13L);
            book.remove(13);
            assertThat(bestId(Side.SELL)).isEmpty();
        }

        @Test
        void should_return_nothing_when_order_already_left() {
            book.rest(order(11, Side.BUY, 9_000, 2));
            book.rest(order(12, Side.BUY, 9_000, 1));
            book.remove(12);

            assertThat(book.remove(12)).isEmpty();
            assertThat(bestId(Side.BUY)).contains(11L);
        }
    }

    private Optional<Long> bestId(Side side) {
        return book.best(side).map(RestingOrder::orderId);
    }

    private static RestingOrder order(long orderId, Side side, long limitPrice, long seq) {
        return new RestingOrder(orderId, new OrderTerms(7, "ALFA", side, limitPrice, 100), 0, seq);
    }
}
