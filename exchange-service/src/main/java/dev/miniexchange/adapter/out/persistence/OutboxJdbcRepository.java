package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.RelayOutboxPort;
import dev.miniexchange.application.port.out.ReopenPendingPort;
import dev.miniexchange.domain.matching.OrderCommand;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class OutboxJdbcRepository implements AppendOutboxPort, RelayOutboxPort, ReopenPendingPort {

    private static final String APPEND_COMMAND = """
            INSERT INTO outbox (event_id, order_id, partition_id, message_key, payload, created_at)
            VALUES (:eventId, :orderId, :partitionId, :symbol, :payload, :now)
            ON CONFLICT (event_id) DO NOTHING;
            """;

    private static final String TRY_LOCK = """
            SELECT pg_try_advisory_xact_lock(4201);
            """;

    private static final String FIND_UNPUBLISHED = """
            SELECT id, partition_id, message_key, payload FROM outbox
            WHERE published_at IS NULL ORDER BY id LIMIT :limit;
            """;

    private static final String MARK_PUBLISHED = """
            UPDATE outbox SET published_at = :now WHERE id = ANY(:ids::bigint[]);
            """;

    private static final String REOPEN_PENDING = """
            UPDATE outbox x SET published_at = NULL
            FROM orders o
            WHERE o.id = x.order_id
              AND o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
              AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
              AND x.published_at < :publishedBefore;
            """;

    private final NamedParameterJdbcTemplate jdbc;
    private final OrderCommandCodec codec;

    @Override
    public void appendIfAbsent(OrderCommand command, String symbol, int partitionId, Instant at) {
        jdbc.update(APPEND_COMMAND, Map.of(
                "eventId", command.eventId(),
                "orderId", command.orderId(),
                "partitionId", partitionId,
                "symbol", symbol,
                "payload", codec.write(command, symbol, at),
                "now", Timestamp.from(at)));
    }

    @Override
    public boolean tryLock() {
        return jdbc.queryForObject(TRY_LOCK, Map.of(), Boolean.class);
    }

    @Override
    public List<OutboxRow> findUnpublished(int limit) {
        return jdbc.query(FIND_UNPUBLISHED, Map.of("limit", limit),
                (row, rowNumber) -> new OutboxRow(row.getLong("id"), row.getInt("partition_id"),
                        row.getString("message_key"), row.getString("payload")));
    }

    @Override
    public void markPublished(List<Long> ids, Instant at) {
        jdbc.update(MARK_PUBLISHED, Map.of("ids", ids.toArray(Long[]::new), "now", Timestamp.from(at)));
    }

    @Override
    public int reopenPending(Instant publishedBefore) {
        return jdbc.update(REOPEN_PENDING, Map.of("publishedBefore", Timestamp.from(publishedBefore)));
    }
}
