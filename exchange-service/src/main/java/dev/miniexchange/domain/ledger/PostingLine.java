package dev.miniexchange.domain.ledger;

/** One change of one bucket. Account 0 is EXTERNAL, the source of all deposits. */
public record PostingLine(long accountId, String asset, Bucket bucket, long amount) {

    public PostingLine {
        if (accountId < 0) {
            throw new IllegalArgumentException("accountId must be 0 or higher, not " + accountId);
        }
        if (asset == null) {
            throw new IllegalArgumentException("asset is missing");
        }
        if (bucket == null) {
            throw new IllegalArgumentException("bucket is missing");
        }
        if (amount == 0) {
            throw new IllegalArgumentException("amount must not be zero");
        }
    }
}
