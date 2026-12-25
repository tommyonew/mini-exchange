package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.matching.LiveOrder;
import java.util.List;

/** The new epoch of a partition, and the live orders from which the engine builds its book. */
public record PartitionClaim(long epoch, List<LiveOrder> liveOrders) {

    public PartitionClaim {
        liveOrders = List.copyOf(liveOrders);
    }
}
