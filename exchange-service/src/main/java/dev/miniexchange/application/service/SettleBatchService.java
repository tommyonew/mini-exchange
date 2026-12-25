package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.matching.CommandFilter;
import dev.miniexchange.domain.matching.EngineResult;
import dev.miniexchange.domain.matching.FilteredBatch;
import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Matches and settles one batch in one transaction, TX-2 of section 4.8. */
@Slf4j
@Service
@RequiredArgsConstructor
public class SettleBatchService implements SettleBatchUseCase {

    private static final String PLACE_EVENT = "PLACE:";

    private final EnginePartitionPort partitions;
    private final EngineJournalPort journal;
    private final PostLedgerPort ledger;
    private final Clock clock;

    @Override
    @Transactional
    public BatchOutcome execute(SettleBatchCommand command) {
        long lastSeq = partitions.lock(command.partitionId(), command.epoch()).orElseThrow(() -> fenced(command));
        FilteredBatch batch = CommandFilter.select(command.commands(), findKnown(command.commands()));
        int processed = batch.accepted().size();
        if (processed == 0) {
            return new BatchOutcome(0, 0, batch.duplicates(), batch.tooEarly());
        }
        long firstSeq = lastSeq + 1;
        long lastUsedSeq = lastSeq + processed;
        List<String> eventIds = batch.accepted().stream().map(OrderCommand::eventId).toList();
        EngineResult result = command.engine().apply(batch.accepted(), firstSeq);
        save(command.partitionId(), eventIds, firstSeq, result);
        partitions.advanceSequence(command.partitionId(), lastUsedSeq);
        BatchOutcome outcome =
                new BatchOutcome(processed, result.trades().size(), batch.duplicates(), batch.tooEarly());
        log.info("Partition {} settled {} as numbers {} to {} in epoch {}: {}",
                command.partitionId(), eventIds, firstSeq, lastUsedSeq, command.epoch(), outcome);
        return outcome;
    }

    private void save(int partitionId, List<String> eventIds, long firstSeq, EngineResult result) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        journal.saveProcessed(partitionId, eventIds, firstSeq, now);
        journal.saveOrderChanges(result.orderChanges(), now);
        if (!result.trades().isEmpty()) {
            journal.saveTrades(result.trades(), now);
        }
        if (!result.postings().isEmpty()) {
            // One call for the whole batch, because the ledger locks the balances in order only inside one call.
            ledger.post(result.postings(), now);
        }
    }

    /** Asks also for the place of every cancel. Without it, the filter takes the cancel for one that came too early. */
    private Set<String> findKnown(List<OrderCommand> commands) {
        Set<String> eventIds = new HashSet<>();
        for (OrderCommand command : commands) {
            eventIds.add(command.eventId());
            if (command instanceof OrderCommand.Cancel) {
                eventIds.add(PLACE_EVENT + command.orderId());
            }
        }
        return journal.findProcessed(eventIds);
    }

    private static PartitionFencedException fenced(SettleBatchCommand command) {
        return new PartitionFencedException(
                "Epoch %d of partition %d is over, because another engine took the partition"
                        .formatted(command.epoch(), command.partitionId()));
    }
}
