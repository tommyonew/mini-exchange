package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.matching.OrderCommand;
import java.util.List;

public interface RunEngineUseCase {

    BatchOutcome execute(int partitionId, List<OrderCommand> commands);
}
