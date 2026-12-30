package dev.miniexchange.domain.matching;

import java.util.List;

/** What is left of a batch, and how many commands were skipped as duplicates or as too early. */
public record FilteredBatch(List<OrderCommand> accepted, int duplicates, int tooEarly) {

    public FilteredBatch {
        accepted = List.copyOf(accepted);
    }
}
