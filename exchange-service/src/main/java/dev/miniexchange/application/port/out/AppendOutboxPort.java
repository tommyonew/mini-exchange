package dev.miniexchange.application.port.out;

import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Instant;

public interface AppendOutboxPort {

    void appendIfAbsent(OrderCommand command, String symbol, int partitionId, Instant at);
}
