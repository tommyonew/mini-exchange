package dev.miniexchange.api;

public record DepositResponse(String depositId, long accountId, String asset, long amount) {
}
