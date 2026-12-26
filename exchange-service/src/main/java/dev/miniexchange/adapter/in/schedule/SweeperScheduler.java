package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Runs the sweeper of section 4.7 at every tick. After an error, Spring logs it once and the next tick tries again. */
@Slf4j
@Component
public class SweeperScheduler {

    private final ReopenPendingUseCase sweeper;
    private final Counter reopened;

    public SweeperScheduler(ReopenPendingUseCase sweeper, MeterRegistry meters) {
        this.sweeper = sweeper;
        this.reopened = meters.counter("exchange.sweeper.reopened");
    }

    /** Counts and logs here and not in the service, because only here the change has committed. */
    @Scheduled(initialDelayString = "${exchange.sweeper.tick}", fixedDelayString = "${exchange.sweeper.tick}")
    public void reopenPending() {
        int commands = sweeper.execute();
        if (commands > 0) {
            reopened.increment(commands);
            log.info("The sweeper has marked {} commands as unsent, because they had no effect yet", commands);
        }
    }
}
