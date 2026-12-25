package dev.miniexchange.api;

/** The numbers are objects, so that a missing field is null and not zero. */
public record DepositRequest(String depositId, Long accountId, String asset, Long amount) {
}
