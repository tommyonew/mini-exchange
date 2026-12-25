package dev.miniexchange.domain.order;

/** Partition, sequence number of the taker and fill number together are the id of a trade. */
public record Trade(int partitionId, long seq, int fillNo, String symbol,
                    long makerOrderId, long takerOrderId, long price, long quantity) {
}
