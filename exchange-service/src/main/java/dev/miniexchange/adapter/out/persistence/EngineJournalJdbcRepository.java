package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.order.Trade;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class EngineJournalJdbcRepository implements EngineJournalPort {

    private static final String FIND_PROCESSED = """
            SELECT event_id FROM processed_event WHERE event_id = ANY(:eventIds::text[]);
            """;

    private static final String SAVE_PROCESSED = """
            INSERT INTO processed_event (event_id, partition_id, seq, processed_at)
            SELECT e.event_id, :partitionId, :firstSeq + e.position - 1, :now
            FROM unnest(:eventIds::text[]) WITH ORDINALITY AS e(event_id, position);
            """;

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public Set<String> findProcessed(Set<String> eventIds) {
        return Set.copyOf(jdbc.queryForList(FIND_PROCESSED,
                Map.of("eventIds", eventIds.toArray(String[]::new)), String.class));
    }

    @Override
    public void saveProcessed(int partitionId, List<String> eventIds, long firstSeq, Instant at) {
        jdbc.update(SAVE_PROCESSED, Map.of(
                "partitionId", partitionId,
                "eventIds", eventIds.toArray(String[]::new),
                "firstSeq", firstSeq,
                "now", Timestamp.from(at)));
    }

    @Override
    public void saveOrderChanges(List<OrderChange> changes, Instant at) {
    }

    @Override
    public void saveTrades(List<Trade> trades, Instant at) {
    }
}
