package dev.miniexchange.domain.matching;

import java.util.List;

/** Matches the orders of one partition by rules M1 to M5 of section 3.2. */
public final class MatchingEngine {

    private MatchingEngine() {
    }

    public static MatchingEngine restore(int partitionId, List<LiveOrder> liveOrdersBySeq) {
        return new MatchingEngine();
    }

    /** The first command gets firstSeq, the next one firstSeq + 1, and so on. */
    public EngineResult apply(List<OrderCommand> commands, long firstSeq) {
        return new EngineResult(List.of(), List.of(), List.of());
    }
}
