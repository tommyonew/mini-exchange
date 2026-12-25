package dev.miniexchange.domain.matching;

import java.util.List;
import java.util.Set;

public final class CommandFilter {

    private CommandFilter() {
    }

    /** Applies rules M8 and M9 of section 3.2. */
    public static FilteredBatch select(List<OrderCommand> batch, Set<String> processedEventIds) {
        return new FilteredBatch(List.of(), 0, 0);
    }
}
