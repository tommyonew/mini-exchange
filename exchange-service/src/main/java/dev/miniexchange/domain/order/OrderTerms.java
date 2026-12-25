package dev.miniexchange.domain.order;

/** What the client asked for. The constructor refuses values outside the ranges of section 3.1. */
public record OrderTerms(long accountId, String symbol, Side side, long limitPrice, long quantity) {

    private static final long MAX_LIMIT_PRICE = 100_000_000;
    private static final long MAX_QUANTITY = 10_000_000;

    public OrderTerms {
        if (accountId < 1) {
            throw new IllegalArgumentException("accountId must be 1 or higher, not " + accountId);
        }
        if (symbol == null) {
            throw new IllegalArgumentException("symbol is missing");
        }
        if (side == null) {
            throw new IllegalArgumentException("side is missing");
        }
        if (limitPrice < 1 || limitPrice > MAX_LIMIT_PRICE) {
            throw new IllegalArgumentException("limitPrice must be 1 to " + MAX_LIMIT_PRICE + ", not " + limitPrice);
        }
        if (quantity < 1 || quantity > MAX_QUANTITY) {
            throw new IllegalArgumentException("quantity must be 1 to " + MAX_QUANTITY + ", not " + quantity);
        }
    }
}
