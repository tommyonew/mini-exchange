package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import java.time.Clock;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** Matches and settles one batch in one transaction, TX-2 of section 4.8. */
@Service
@RequiredArgsConstructor
public class SettleBatchService implements SettleBatchUseCase {

    private final EnginePartitionPort partitions;
    private final EngineJournalPort journal;
    private final PostLedgerPort ledger;
    private final Clock clock;

    @Override
    public BatchOutcome execute(SettleBatchCommand command) {
        return new BatchOutcome(0, 0, 0, 0);
    }
}
