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
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Keeps one engine for each partition, section 4.8. It has no transaction of its own. So the claim and the batch have
 * committed when they return.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RunEngineService implements RunEngineUseCase {

    private final ClaimPartitionUseCase claimPartition;
    private final SettleBatchUseCase settleBatch;
    private final Clock clock;

    // A number that is not in engine_partition gets a lock too, but its claim fails every time.
    private final Map<Integer, Lock> locks = new ConcurrentHashMap<>();
    private final Map<Integer, ClaimedEngine> engines = new ConcurrentHashMap<>();

    @Override
    public BatchOutcome execute(int partitionId, List<OrderCommand> commands) {
        Lock lock = locks.computeIfAbsent(partitionId, id -> new ReentrantLock());
        lock.lock();
        try {
            return settle(partitionId, commands);
        } finally {
            lock.unlock();
        }
    }

    private BatchOutcome settle(int partitionId, List<OrderCommand> commands) {
        // The map gives the engine away and gets it back only after the commit. So any error, also one of the JVM,
        // leaves no engine behind whose book is ahead of the database.
        ClaimedEngine claimed = Optional.ofNullable(engines.remove(partitionId)).orElseGet(() -> claim(partitionId));
        BatchOutcome outcome = settleBatch.execute(
                new SettleBatchCommand(partitionId, claimed.epoch(), commands, claimed.engine()));
        if (outcome.processed() > 0) {
            log.info("Partition {} settled a batch in epoch {}: {}, {}", partitionId, claimed.epoch(),
                    commands.stream().map(OrderCommand::eventId).toList(), outcome);
        }
        engines.put(partitionId, claimed);
        return outcome;
    }

    private ClaimedEngine claim(int partitionId) {
        long start = clock.millis();
        PartitionClaim claim = claimPartition.execute(partitionId);
        MatchingEngine engine = MatchingEngine.restore(partitionId, claim.liveOrders());
        log.info("Partition {} has a new engine in epoch {}: {} live orders, {} ms", partitionId, claim.epoch(),
                claim.liveOrders().size(), clock.millis() - start);
        return new ClaimedEngine(claim.epoch(), engine);
    }

    /** An engine is only right together with the epoch of the claim that gave its orders. */
    private record ClaimedEngine(long epoch, MatchingEngine engine) {
    }
}
