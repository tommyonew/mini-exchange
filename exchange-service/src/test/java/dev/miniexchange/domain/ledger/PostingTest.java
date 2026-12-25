package dev.miniexchange.domain.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class PostingTest {

    private static final PostingLine FROM_AVAILABLE = new PostingLine(7, "IDR", Bucket.AVAILABLE, -910_000);
    private static final PostingLine TO_HELD = new PostingLine(7, "IDR", Bucket.HELD, 910_000);

    @Nested
    class Lines {

        @Test
        void should_refuse_posting_when_lines_do_not_add_up_to_zero() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> hold(FROM_AVAILABLE, new PostingLine(7, "IDR", Bucket.HELD, 909_999)))
                    .withMessageContaining("HOLD:2");
        }

        @Test
        void should_refuse_posting_when_only_the_sum_over_all_assets_is_zero() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> hold(FROM_AVAILABLE, new PostingLine(7, "ALFA", Bucket.HELD, 910_000)))
                    .withMessageContaining("HOLD:2");
        }

        @Test
        void should_accept_posting_when_each_asset_adds_up_to_zero() {
            List<PostingLine> trade = List.of(
                    new PostingLine(7, "IDR", Bucket.HELD, -910_000),
                    new PostingLine(8, "IDR", Bucket.AVAILABLE, 900_000),
                    new PostingLine(8, "ALFA", Bucket.HELD, -100),
                    new PostingLine(7, "ALFA", Bucket.AVAILABLE, 100),
                    new PostingLine(7, "IDR", Bucket.AVAILABLE, 10_000));

            assertThat(new Posting(PostingKind.TRADE, "TRADE:0:2:1", trade).lines()).isEqualTo(trade);
        }

        /** Without a check, these three lines wrap around to exactly zero. */
        @Test
        void should_refuse_posting_when_the_sum_does_not_fit_in_a_long() {
            assertThatExceptionOfType(ArithmeticException.class).isThrownBy(() -> hold(
                    new PostingLine(7, "IDR", Bucket.HELD, Long.MAX_VALUE),
                    new PostingLine(7, "IDR", Bucket.HELD, Long.MAX_VALUE),
                    new PostingLine(7, "IDR", Bucket.HELD, 2)));
        }

        @ParameterizedTest
        @NullAndEmptySource
        void should_refuse_posting_when_it_has_no_lines(List<PostingLine> lines) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new Posting(PostingKind.HOLD, "HOLD:2", lines))
                    .withMessageContaining("lines");
        }

        @Test
        void should_keep_its_own_lines_when_the_list_of_the_caller_changes() {
            List<PostingLine> lines = new ArrayList<>(List.of(FROM_AVAILABLE, TO_HELD));
            Posting posting = new Posting(PostingKind.HOLD, "HOLD:2", lines);

            lines.clear();

            assertThat(posting.lines()).containsExactly(FROM_AVAILABLE, TO_HELD).isUnmodifiable();
        }
    }

    @Nested
    class Line {

        @Test
        void should_refuse_line_when_amount_is_zero() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new PostingLine(7, "IDR", Bucket.HELD, 0))
                    .withMessageContaining("amount");
        }

        @ParameterizedTest
        @ValueSource(longs = {-1, 1})
        void should_accept_line_when_amount_is_next_to_zero(long amount) {
            assertThat(new PostingLine(7, "IDR", Bucket.HELD, amount).amount()).isEqualTo(amount);
        }

        @Test
        void should_refuse_line_when_account_is_negative() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new PostingLine(-1, "IDR", Bucket.AVAILABLE, 100))
                    .withMessageContaining("accountId");
        }

        @Test
        void should_accept_line_when_account_is_external() {
            assertThat(new PostingLine(0, "IDR", Bucket.AVAILABLE, -100).accountId()).isZero();
        }

        @Test
        void should_refuse_line_when_asset_is_missing() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new PostingLine(7, null, Bucket.HELD, 100))
                    .withMessageContaining("asset");
        }

        @Test
        void should_refuse_line_when_bucket_is_missing() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new PostingLine(7, "IDR", null, 100))
                    .withMessageContaining("bucket");
        }
    }

    @Nested
    class Reference {

        @ParameterizedTest
        @NullSource
        @ValueSource(strings = {"", "2", "HOLD", "HOLD2", "hold:2", "RELEASE:2", "HOLDS:2", " HOLD:2"})
        void should_refuse_reference_when_it_does_not_start_with_kind(String ref) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new Posting(PostingKind.HOLD, ref, List.of(FROM_AVAILABLE, TO_HELD)))
                    .withMessageContaining("HOLD:");
        }

        @Test
        void should_refuse_posting_when_kind_is_missing() {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> new Posting(null, "null:2", List.of(FROM_AVAILABLE, TO_HELD)))
                    .withMessageContaining("kind");
        }
    }

    private static Posting hold(PostingLine... lines) {
        return new Posting(PostingKind.HOLD, "HOLD:2", List.of(lines));
    }
}
