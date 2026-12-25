package dev.miniexchange.domain.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Alice and Bob, their orders and their trade are the worked example of section 3.5. */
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
}
