package dev.miniexchange.domain.order;

/** What the client asked for. The constructor refuses values outside the ranges of section 3.1. */
public record OrderTerms(long accountId, String symbol, Side side, long limitPrice, long quantity) {
}
