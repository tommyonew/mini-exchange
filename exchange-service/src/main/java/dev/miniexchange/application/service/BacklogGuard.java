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

    public void recount() {
    }

    public long waiting() {
        return 0;
    }

    public boolean isFull() {
        return false;
    }
}
