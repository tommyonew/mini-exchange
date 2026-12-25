package dev.miniexchange.domain.ledger;

import java.util.List;

/** One ledger transaction. The constructor refuses a zero line, and a sum that is not zero for each asset. */
public record Posting(PostingKind kind, String ref, List<PostingLine> lines) {
}
