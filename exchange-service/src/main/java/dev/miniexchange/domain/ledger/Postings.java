package dev.miniexchange.domain.ledger;

import java.util.List;

/** Builds the postings of section 3.4. Their lines have the order of its table. */
public final class Postings {

    private static final long EXTERNAL = 0;

    private Postings() {
    }

    public static Posting deposit(Deposit deposit) {
        return new Posting(PostingKind.DEPOSIT, "DEPOSIT:" + deposit.depositId(), List.of(
                new PostingLine(EXTERNAL, deposit.asset(), Bucket.AVAILABLE, -deposit.amount()),
                new PostingLine(deposit.accountId(), deposit.asset(), Bucket.AVAILABLE, deposit.amount())));
    }
}
