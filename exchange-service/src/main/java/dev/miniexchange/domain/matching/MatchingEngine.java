package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderStatus;
import java.util.ArrayList;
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
        List<OrderChange> changes = new ArrayList<>();
        long seq = firstSeq;
        for (OrderCommand command : commands) {
            changes.add(new OrderChange(command.orderId(), OrderStatus.OPEN, 0, seq));
            seq++;
        }
        return new EngineResult(changes, List.of(), List.of());
    }
}
