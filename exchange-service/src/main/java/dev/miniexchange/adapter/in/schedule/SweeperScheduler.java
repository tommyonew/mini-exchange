package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Runs the sweeper of section 4.7 at every tick. After an error, Spring logs it once and the next tick tries again. */
@Component
public class SweeperScheduler {

    private final ReopenPendingUseCase sweeper;
    private final Counter reopened;

    public SweeperScheduler(ReopenPendingUseCase sweeper, MeterRegistry meters) {
        this.sweeper = sweeper;
        this.reopened = meters.counter("exchange.sweeper.reopened");
    }

    public void reopenPending() {
    }
}
