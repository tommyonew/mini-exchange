package dev.miniexchange.domain.ledger;

/** One change of one bucket. Account 0 is EXTERNAL, the source of all deposits. */
public record PostingLine(long accountId, String asset, Bucket bucket, long amount) {
}
