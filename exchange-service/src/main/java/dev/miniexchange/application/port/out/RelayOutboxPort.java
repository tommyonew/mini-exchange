package dev.miniexchange.application.port.out;

import java.time.Instant;
import java.util.List;

public interface RelayOutboxPort {

    /** Returns false when another relay is at work. */
    boolean tryLock();

    List<OutboxRow> findUnpublished(int limit);

    void markPublished(List<Long> ids, Instant at);
}
