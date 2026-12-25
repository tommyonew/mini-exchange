package dev.miniexchange.application.port.in;

public record BalanceView(String asset, long available, long held) {
}
