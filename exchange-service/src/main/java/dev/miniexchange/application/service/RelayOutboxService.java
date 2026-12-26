package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.PublishCommandsPort;
import dev.miniexchange.application.port.out.RelayOutboxPort;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Sends commands from the outbox to Kafka, section 4.6. The transaction stays open until Kafka has confirmed all. */
@Slf4j
@Service
@RequiredArgsConstructor
public class RelayOutboxService implements RelayOutboxUseCase {

    private final RelayOutboxPort outbox;
    private final PublishCommandsPort commands;
    private final ExchangeSettings settings;
    private final Clock clock;

    @Override
    @Transactional
    public int execute() {
        if (!outbox.tryLock()) {
            return 0;
        }
        List<OutboxRow> rows = outbox.findUnpublished(settings.relayBatchSize());
        if (rows.isEmpty()) {
            return 0;
        }
        commands.publish(rows);
        List<Long> ids = rows.stream().map(OutboxRow::id).toList();
        outbox.markPublished(ids, clock.instant().truncatedTo(ChronoUnit.MICROS));
        log.info("Kafka has confirmed the outbox rows {}", ids);
        return rows.size();
    }
}
