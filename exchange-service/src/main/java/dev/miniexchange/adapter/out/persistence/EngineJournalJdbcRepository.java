package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.order.Trade;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class EngineJournalJdbcRepository implements EngineJournalPort {

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public Set<String> findProcessed(Set<String> eventIds) {
        return Set.of();
    }

    @Override
    public void saveProcessed(int partitionId, List<String> eventIds, long firstSeq, Instant at) {
    }

    @Override
    public void saveOrderChanges(List<OrderChange> changes, Instant at) {
    }

    @Override
    public void saveTrades(List<Trade> trades, Instant at) {
    }
}
