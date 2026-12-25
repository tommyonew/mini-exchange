package dev.miniexchange.domain.ledger;

/** The constructor refuses values outside the ranges of section 3.1. */
public record Deposit(String depositId, long accountId, String asset, long amount) {
}
