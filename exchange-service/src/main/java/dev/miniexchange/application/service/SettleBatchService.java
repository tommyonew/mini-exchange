package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.matching.CommandFilter;
import dev.miniexchange.domain.matching.FilteredBatch;
import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Clock;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Matches and settles one batch in one transaction, TX-2 of section 4.8. */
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
        partitions.lock(command.partitionId(), command.epoch()).orElseThrow(() -> fenced(command));
        FilteredBatch batch = CommandFilter.select(command.commands(), findKnown(command.commands()));
        return new BatchOutcome(0, 0, batch.duplicates(), batch.tooEarly());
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
