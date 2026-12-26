package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.service.BacklogGuard;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class BacklogScheduler implements MeterBinder {

    private final BacklogGuard backlog;

    public void countBacklog() {
    }

    @Override
    public void bindTo(MeterRegistry registry) {
    }
}
