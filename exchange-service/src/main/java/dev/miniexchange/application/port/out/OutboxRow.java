package dev.miniexchange.application.port.out;

/** One unsent command. The key is the symbol. */
public record OutboxRow(long id, int partitionId, String key, String payload) {
}
