package dev.miniexchange.application.port.out;

import dev.miniexchange.domain.matching.LiveOrder;
import java.util.List;
import java.util.OptionalLong;

public interface EnginePartitionPort {

    long claim(int partitionId);

    List<LiveOrder> findLiveOrders(int partitionId);

    /** Returns the last sequence number, or nothing when another engine took over. */
    OptionalLong lock(int partitionId, long epoch);

    void advanceSequence(int partitionId, long lastSeq);
}
