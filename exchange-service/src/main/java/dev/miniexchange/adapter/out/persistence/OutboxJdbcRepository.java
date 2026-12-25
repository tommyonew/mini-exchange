package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.domain.matching.OrderCommand;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class OutboxJdbcRepository implements AppendOutboxPort {

    private static final String APPEND_COMMAND = """
            INSERT INTO outbox (event_id, order_id, partition_id, message_key, payload, created_at)
            VALUES (:eventId, :orderId, :partitionId, :symbol, :payload, :now)
            ON CONFLICT (event_id) DO NOTHING;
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
}
