package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.matching.LiveOrder;
import java.util.List;
import java.util.OptionalLong;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class EnginePartitionJdbcRepository implements EnginePartitionPort {

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public long claim(int partitionId) {
        return 0;
    }

    @Override
    public List<LiveOrder> findLiveOrders(int partitionId) {
        return List.of();
    }

    @Override
    public OptionalLong lock(int partitionId, long epoch) {
        return OptionalLong.empty();
    }

    @Override
    public void advanceSequence(int partitionId, long lastSeq) {
    }
}
