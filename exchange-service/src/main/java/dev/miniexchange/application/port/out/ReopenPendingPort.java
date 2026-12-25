package dev.miniexchange.application.port.out;

import java.time.Instant;

public interface ReopenPendingPort {

    int reopenPending(Instant publishedBefore);
}
