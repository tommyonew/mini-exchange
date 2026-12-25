package dev.miniexchange.application.port.out;

import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.order.Trade;
import java.time.Instant;
import java.util.List;
import java.util.Set;

public interface EngineJournalPort {

    Set<String> findProcessed(Set<String> eventIds);

    void saveProcessed(int partitionId, List<String> eventIds, long firstSeq, Instant at);

    void saveOrderChanges(List<OrderChange> changes, Instant at);

    /** Called only when there is a trade. */
    void saveTrades(List<Trade> trades, Instant at);
}
