package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.matching.LiveOrder;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class EnginePartitionJdbcRepository implements EnginePartitionPort {

    private static final String CLAIM = """
            UPDATE engine_partition SET epoch = epoch + 1 WHERE partition_id = :partitionId RETURNING epoch;
            """;

    private static final String FIND_LIVE_ORDERS = """
            SELECT o.id, o.account_id, o.symbol, o.side, o.limit_price, o.quantity, o.filled_quantity, o.engine_seq
            FROM orders o JOIN instrument i ON i.symbol = o.symbol
            WHERE i.partition_id = :partitionId AND o.status IN ('OPEN', 'PARTIALLY_FILLED')
            ORDER BY o.engine_seq;
            """;

    private static final String LOCK = """
            SELECT last_seq FROM engine_partition WHERE partition_id = :partitionId AND epoch = :epoch FOR UPDATE;
            """;

    private static final String ADVANCE_SEQUENCE = """
            UPDATE engine_partition SET last_seq = :lastSeq WHERE partition_id = :partitionId;
            """;

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public long claim(int partitionId) {
        return jdbc.queryForObject(CLAIM, Map.of("partitionId", partitionId), Long.class);
    }

    @Override
    public List<LiveOrder> findLiveOrders(int partitionId) {
        return jdbc.query(FIND_LIVE_ORDERS, Map.of("partitionId", partitionId),
                (order, rowNumber) -> toLiveOrder(order));
    }

    @Override
    public OptionalLong lock(int partitionId, long epoch) {
        return jdbc.queryForList(LOCK, Map.of("partitionId", partitionId, "epoch", epoch), Long.class).stream()
                .mapToLong(Long::longValue)
                .findFirst();
    }

    @Override
    public void advanceSequence(int partitionId, long lastSeq) {
        jdbc.update(ADVANCE_SEQUENCE, Map.of("partitionId", partitionId, "lastSeq", lastSeq));
    }

    private static LiveOrder toLiveOrder(ResultSet order) throws SQLException {
        OrderTerms terms = new OrderTerms(order.getLong("account_id"), order.getString("symbol"),
                Side.valueOf(order.getString("side")), order.getLong("limit_price"), order.getLong("quantity"));
        return new LiveOrder(order.getLong("id"), terms, order.getLong("filled_quantity"), order.getLong("engine_seq"));
    }
}
