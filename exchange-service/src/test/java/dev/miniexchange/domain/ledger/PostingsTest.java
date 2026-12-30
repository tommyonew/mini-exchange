package dev.miniexchange.domain.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Bob sells 100 ALFA at 9,000 or more, and Alice buys 100 at 9,100 or less. They trade at 9,000. */
class PostingsTest {

    private static final long EXTERNAL = 0;
    private static final long ALICE = 7;
    private static final long BOB = 8;

    private static final OrderTerms BOB_SELLS = new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100);
    private static final OrderTerms ALICE_BUYS = new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, 100);

    @Nested
    class Deposits {

        @Test
        void should_take_deposit_from_external() {
            Posting posting = Postings.deposit(new Deposit("alice-1", ALICE, "IDR", 1_000_000));

            assertThat(posting).isEqualTo(new Posting(PostingKind.DEPOSIT, "DEPOSIT:alice-1", List.of(
                    new PostingLine(EXTERNAL, "IDR", Bucket.AVAILABLE, -1_000_000),
                    new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 1_000_000))));
        }

        @Test
        void should_deposit_shares_when_asset_is_a_symbol() {
            Posting posting = Postings.deposit(new Deposit("bob-1", BOB, "ALFA", 100));

            assertThat(posting).isEqualTo(new Posting(PostingKind.DEPOSIT, "DEPOSIT:bob-1", List.of(
                    new PostingLine(EXTERNAL, "ALFA", Bucket.AVAILABLE, -100),
                    new PostingLine(BOB, "ALFA", Bucket.AVAILABLE, 100))));
        }
    }

    @Nested
    class Holds {

        @Test
        void should_hold_shares_when_side_is_sell() {
            Posting posting = Postings.hold(1, BOB_SELLS);

            assertThat(posting).isEqualTo(new Posting(PostingKind.HOLD, "HOLD:1", List.of(
                    new PostingLine(BOB, "ALFA", Bucket.AVAILABLE, -100),
                    new PostingLine(BOB, "ALFA", Bucket.HELD, 100))));
        }

        @Test
        void should_hold_cash_when_side_is_buy() {
            Posting posting = Postings.hold(2, ALICE_BUYS);

            assertThat(posting).isEqualTo(new Posting(PostingKind.HOLD, "HOLD:2", List.of(
                    new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, -910_000),
                    new PostingLine(ALICE, "IDR", Bucket.HELD, 910_000))));
        }
    }

    @Nested
    class Releases {

        @Test
        void should_release_only_the_open_rest() {
            Posting posting = Postings.release(2, ALICE_BUYS, 40);

            assertThat(posting).isEqualTo(new Posting(PostingKind.RELEASE, "RELEASE:2", List.of(
                    new PostingLine(ALICE, "IDR", Bucket.HELD, -364_000),
                    new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 364_000))));
        }

        @Test
        void should_release_shares_when_side_is_sell() {
            Posting posting = Postings.release(1, BOB_SELLS, 30);

            assertThat(posting).isEqualTo(new Posting(PostingKind.RELEASE, "RELEASE:1", List.of(
                    new PostingLine(BOB, "ALFA", Bucket.HELD, -30),
                    new PostingLine(BOB, "ALFA", Bucket.AVAILABLE, 30))));
        }

        /** Without a check, 4 times this quantity wraps around to exactly 4. */
        @Test
        void should_refuse_release_when_the_amount_does_not_fit_in_a_long() {
            OrderTerms terms = new OrderTerms(ALICE, "ALFA", Side.BUY, 4, 100);

            assertThatExceptionOfType(ArithmeticException.class)
                    .isThrownBy(() -> Postings.release(2, terms, 4_611_686_018_427_387_905L));
        }
    }

    @Nested
    class Trades {

        /** Bob is the maker, so the price is his limit. */
        @Test
        void should_build_five_lines_when_buyer_pays_less_than_the_limit() {
            Trade trade = new Trade(0, 2, 1, "ALFA", 1, 2, 9_000, 100);

            assertThat(Postings.trade(trade, ALICE_BUYS, BOB_SELLS))
                    .isEqualTo(new Posting(PostingKind.TRADE, "TRADE:0:2:1", List.of(
                            new PostingLine(ALICE, "IDR", Bucket.HELD, -910_000),
                            new PostingLine(BOB, "IDR", Bucket.AVAILABLE, 900_000),
                            new PostingLine(BOB, "ALFA", Bucket.HELD, -100),
                            new PostingLine(ALICE, "ALFA", Bucket.AVAILABLE, 100),
                            new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 10_000))));
        }

        /** Alice is the maker, so the price is her limit. Bob gets more than he asked for. */
        @Test
        void should_leave_out_fifth_line_when_price_is_the_limit() {
            Trade trade = new Trade(3, 57, 4, "ALFA", 2, 1, 9_100, 100);

            assertThat(Postings.trade(trade, ALICE_BUYS, BOB_SELLS))
                    .isEqualTo(new Posting(PostingKind.TRADE, "TRADE:3:57:4", List.of(
                            new PostingLine(ALICE, "IDR", Bucket.HELD, -910_000),
                            new PostingLine(BOB, "IDR", Bucket.AVAILABLE, 910_000),
                            new PostingLine(BOB, "ALFA", Bucket.HELD, -100),
                            new PostingLine(ALICE, "ALFA", Bucket.AVAILABLE, 100))));
        }

        @Test
        void should_move_only_the_traded_quantity_when_both_orders_are_larger() {
            Trade trade = new Trade(0, 2, 1, "ALFA", 1, 2, 9_000, 40);

            assertThat(Postings.trade(trade, ALICE_BUYS, BOB_SELLS))
                    .isEqualTo(new Posting(PostingKind.TRADE, "TRADE:0:2:1", List.of(
                            new PostingLine(ALICE, "IDR", Bucket.HELD, -364_000),
                            new PostingLine(BOB, "IDR", Bucket.AVAILABLE, 360_000),
                            new PostingLine(BOB, "ALFA", Bucket.HELD, -40),
                            new PostingLine(ALICE, "ALFA", Bucket.AVAILABLE, 40),
                            new PostingLine(ALICE, "IDR", Bucket.AVAILABLE, 4_000))));
        }

        /** Without a check, 4 times this price wraps around to exactly 4, and the lines still add up to zero. */
        @Test
        void should_refuse_trade_when_the_amount_does_not_fit_in_a_long() {
            Trade trade = new Trade(0, 2, 1, "ALFA", 1, 2, 4_611_686_018_427_387_905L, 4);

            assertThatExceptionOfType(ArithmeticException.class)
                    .isThrownBy(() -> Postings.trade(trade, ALICE_BUYS, BOB_SELLS));
        }
    }
}
