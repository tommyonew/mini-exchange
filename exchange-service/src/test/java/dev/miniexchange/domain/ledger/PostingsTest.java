package dev.miniexchange.domain.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Alice and Bob, their orders and their trade are the worked example of section 3.5. */
class PostingsTest {

    private static final long EXTERNAL = 0;
    private static final long ALICE = 7;
    private static final long BOB = 8;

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
}
