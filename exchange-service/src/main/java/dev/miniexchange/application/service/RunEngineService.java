package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** Keeps one engine for each partition, section 4.8. */
@Service
@RequiredArgsConstructor
public class RunEngineService implements RunEngineUseCase {

    private final ClaimPartitionUseCase claimPartition;
    private final SettleBatchUseCase settleBatch;
    private final Clock clock;

    private final Map<Integer, ClaimedEngine> engines = new ConcurrentHashMap<>();

    @Override
    public BatchOutcome execute(int partitionId, List<OrderCommand> commands) {
        ClaimedEngine claimed = engines.computeIfAbsent(partitionId, this::claim);
        return settleBatch.execute(
                new SettleBatchCommand(partitionId, claimed.epoch(), commands, claimed.engine()));
    }

    private ClaimedEngine claim(int partitionId) {
        PartitionClaim claim = claimPartition.execute(partitionId);
        return new ClaimedEngine(claim.epoch(), MatchingEngine.restore(partitionId, claim.liveOrders()));
    }

    /** An engine is only right together with the epoch of the claim that gave its orders. */
    private record ClaimedEngine(long epoch, MatchingEngine engine) {
    }
}
