package dev.miniexchange.domain.matching;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Leaves out the commands that must not reach the engine. No command is lost: a duplicate took effect before, and the
 * sweeper sends a cancel again that came too early.
 */
public final class CommandFilter {

    private static final String PLACE_EVENT = "PLACE:";

    private CommandFilter() {
    }

    /**
     * Skips duplicates, and cancels that come before their order. The processed ids must include the place of every
     * cancel in the batch, if it was processed. Otherwise the cancel looks too early.
     */
    public static FilteredBatch select(List<OrderCommand> batch, Set<String> processedEventIds) {
        Set<String> known = new HashSet<>(processedEventIds);
        List<OrderCommand> accepted = new ArrayList<>();
        int duplicates = 0;
        int tooEarly = 0;
        for (OrderCommand command : batch) {
            if (known.contains(command.eventId())) {
                duplicates++;
            } else if (command instanceof OrderCommand.Cancel && !known.contains(PLACE_EVENT + command.orderId())) {
                // Its id stays unknown, because nothing records it. So a copy after the place is not a duplicate.
                tooEarly++;
            } else {
                known.add(command.eventId());
                accepted.add(command);
            }
        }
        return new FilteredBatch(accepted, duplicates, tooEarly);
    }
}
