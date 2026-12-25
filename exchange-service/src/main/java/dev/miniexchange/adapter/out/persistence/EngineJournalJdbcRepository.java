package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.order.Trade;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.IncorrectUpdateSemanticsDataAccessException;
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

    private static final String SAVE_ORDER_CHANGES = """
            UPDATE orders o
            SET status = n.status, filled_quantity = n.filled, engine_seq = n.seq,
                processed_at = COALESCE(o.processed_at, :now)
            FROM unnest(:orderIds::bigint[], :statuses::text[], :filled::bigint[], :seqs::bigint[])
                AS n(id, status, filled, seq)
            WHERE o.id = n.id;
            """;

    private static final String SAVE_TRADES = """
            INSERT INTO trade (partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity,
                               executed_at)
            SELECT :partitionId, t.seq, t.fill_no, t.symbol, t.maker, t.taker, t.price, t.quantity, :now
            FROM unnest(:seqs::bigint[], :fillNos::int[], :symbols::text[], :makers::bigint[], :takers::bigint[],
                        :prices::bigint[], :quantities::bigint[])
              AS t(seq, fill_no, symbol, maker, taker, price, quantity);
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
        Long[] orderIds = longs(changes, OrderChange::orderId);
        int changed = jdbc.update(SAVE_ORDER_CHANGES, Map.of(
                "orderIds", orderIds,
                "statuses", changes.stream().map(change -> change.status().name()).toArray(String[]::new),
                "filled", longs(changes, OrderChange::filledQuantity),
                "seqs", longs(changes, OrderChange::seq),
                "now", Timestamp.from(at)));
        if (changed != changes.size()) {
            throw new IncorrectUpdateSemanticsDataAccessException(
                    "Changed %d of %d orders. A message may belong to another database, see trap T16. Orders: %s"
                            .formatted(changed, changes.size(), Arrays.toString(orderIds)));
        }
    }

    @Override
    public void saveTrades(List<Trade> trades, Instant at) {
        // One engine makes all trades of a batch, so they all have the same partition.
        int partitionId = trades.get(0).partitionId();
        jdbc.update(SAVE_TRADES, Map.of(
                "partitionId", partitionId,
                "seqs", longs(trades, Trade::seq),
                "fillNos", trades.stream().map(Trade::fillNo).toArray(Integer[]::new),
                "symbols", trades.stream().map(Trade::symbol).toArray(String[]::new),
                "makers", longs(trades, Trade::makerOrderId),
                "takers", longs(trades, Trade::takerOrderId),
                "prices", longs(trades, Trade::price),
                "quantities", longs(trades, Trade::quantity),
                "now", Timestamp.from(at)));
    }

    private static <T> Long[] longs(List<T> rows, Function<T, Long> column) {
        return rows.stream().map(column).toArray(Long[]::new);
    }
}
