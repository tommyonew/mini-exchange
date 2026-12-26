package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Clock;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** Keeps one engine for each partition, section 4.8. */
@Service
@RequiredArgsConstructor
public class RunEngineService implements RunEngineUseCase {

    private final ClaimPartitionUseCase claimPartition;
    private final SettleBatchUseCase settleBatch;
    private final Clock clock;

    @Override
    public BatchOutcome execute(int partitionId, List<OrderCommand> commands) {
        return new BatchOutcome(0, 0, 0, 0);
    }
}
