package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import java.util.List;

/** The engine got its book with the claim that gave this epoch. */
public record SettleBatchCommand(int partitionId, long epoch, List<OrderCommand> commands, MatchingEngine engine) {

    public SettleBatchCommand {
        commands = List.copyOf(commands);
    }
}
