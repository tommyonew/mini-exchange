package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.service.BacklogGuard;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** When a count fails, Spring logs the error and the next tick counts again. */
@Component
@RequiredArgsConstructor
public class BacklogScheduler implements MeterBinder {

    private final BacklogGuard backlog;

    @Scheduled(initialDelayString = "${exchange.backlog.tick}", fixedDelayString = "${exchange.backlog.tick}")
    public void countBacklog() {
        backlog.recount();
    }

    /** The registry holds the guard only weakly. That is enough, because the guard is a bean and never goes away. */
    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("exchange.backlog", backlog, BacklogGuard::waiting)
                .description("Orders that wait for the engine")
                .register(registry);
    }
}
