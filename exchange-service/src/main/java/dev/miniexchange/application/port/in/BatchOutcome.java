package dev.miniexchange.application.port.in;

public record BatchOutcome(int processed, int trades, int duplicates, int tooEarly) {
}
