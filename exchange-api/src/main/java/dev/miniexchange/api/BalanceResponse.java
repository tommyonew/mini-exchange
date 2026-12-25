package dev.miniexchange.api;

public record BalanceResponse(String asset, long available, long held) {
}
