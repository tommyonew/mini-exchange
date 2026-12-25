package dev.miniexchange.application.port.in;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SettleBatchCommandTest {

    @Test
    void should_keep_its_own_commands_when_the_list_of_the_caller_changes() {
        OrderCommand cancel = new OrderCommand.Cancel("CANCEL:3", 3);
        List<OrderCommand> commands = new ArrayList<>(List.of(cancel));
        SettleBatchCommand batch = new SettleBatchCommand(0, 5, commands, MatchingEngine.restore(0, List.of()));

        commands.clear();

        assertThat(batch.commands()).containsExactly(cancel).isUnmodifiable();
    }
}
