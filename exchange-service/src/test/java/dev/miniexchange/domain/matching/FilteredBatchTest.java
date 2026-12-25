package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class FilteredBatchTest {

    @Test
    void should_keep_its_own_commands_when_the_list_of_the_caller_changes() {
        OrderCommand cancel = new OrderCommand.Cancel("CANCEL:1", 1);
        List<OrderCommand> commands = new ArrayList<>(List.of(cancel));
        FilteredBatch batch = new FilteredBatch(commands, 0, 0);

        commands.clear();

        assertThat(batch.accepted()).containsExactly(cancel).isUnmodifiable();
    }
}
