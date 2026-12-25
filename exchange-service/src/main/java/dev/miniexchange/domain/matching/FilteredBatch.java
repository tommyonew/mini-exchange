package dev.miniexchange.domain.matching;

import java.util.List;

/** What is left of a batch after rules M8 and M9 of section 3.2, and how many commands each rule skipped. */
public record FilteredBatch(List<OrderCommand> accepted, int duplicates, int tooEarly) {

    public FilteredBatch {
        accepted = List.copyOf(accepted);
    }
}
