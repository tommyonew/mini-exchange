package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import dev.miniexchange.application.port.out.ReopenPendingPort;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** The sweeper of section 4.7. It only marks commands as unsent, and the relay sends them again. */
@Service
@RequiredArgsConstructor
public class ReopenPendingService implements ReopenPendingUseCase {

    private final ReopenPendingPort outbox;
    private final ExchangeSettings settings;
    private final Clock clock;

    @Override
    @Transactional
    public int execute() {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        return outbox.reopenPending(now.minus(settings.sweeperCutOff()));
    }
}
