package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.matching.LiveOrder;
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
        return List.of();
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
}
