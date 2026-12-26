package dev.miniexchange.application.service;

import dev.miniexchange.application.port.out.CountBacklogPort;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/** Keeps the last count of the orders that wait for the engine. So a request reads a number and never counts. */
@Component
@RequiredArgsConstructor
public class BacklogGuard {

    private final CountBacklogPort orders;
    private final ExchangeSettings settings;

    /** The timer writes it, and the threads of the requests read it. */
    private volatile long waiting;

    /** When the count fails, the last one stays. */
    public void recount() {
        waiting = orders.countWaiting();
    }

    public long waiting() {
        return waiting;
    }

    public boolean isFull() {
        return waiting >= settings.backlogLimit();
    }
}
