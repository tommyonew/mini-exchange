package dev.miniexchange.domain.ledger;

import java.util.regex.Pattern;

/** The constructor refuses values outside the ranges of section 3.1. */
public record Deposit(String depositId, long accountId, String asset, long amount) {

    private static final Pattern DEPOSIT_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final long MAX_AMOUNT = 1_000_000_000_000_000L;

    public Deposit {
        if (depositId == null || !DEPOSIT_ID.matcher(depositId).matches()) {
            throw new IllegalArgumentException("depositId must have 1 to 64 letters, digits, - or _");
        }
        if (accountId < 1) {
            throw new IllegalArgumentException("accountId must be 1 or higher, not " + accountId);
        }
        if (asset == null) {
            throw new IllegalArgumentException("asset is missing");
        }
        if (amount < 1 || amount > MAX_AMOUNT) {
            throw new IllegalArgumentException("amount must be 1 to " + MAX_AMOUNT + ", not " + amount);
        }
    }
}
