package dev.miniexchange.domain.ledger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** One ledger transaction. The constructor refuses a zero line, and a sum that is not zero for each asset. */
public record Posting(PostingKind kind, String ref, List<PostingLine> lines) {

    public Posting {
        if (kind == null) {
            throw new IllegalArgumentException("kind is missing");
        }
        if (ref == null || !ref.startsWith(kind + ":")) {
            throw new IllegalArgumentException("ref must start with " + kind + ":, not " + ref);
        }
        if (lines == null || lines.isEmpty()) {
            throw new IllegalArgumentException(ref + " has no lines");
        }
        lines = List.copyOf(lines);
        Map<String, Long> sums = sumsByAsset(lines);
        if (sums.values().stream().anyMatch(sum -> sum != 0)) {
            throw new IllegalArgumentException(ref + " does not add up to zero: " + sums);
        }
    }

    private static Map<String, Long> sumsByAsset(List<PostingLine> lines) {
        Map<String, Long> sums = new HashMap<>();
        for (PostingLine line : lines) {
            sums.merge(line.asset(), line.amount(), Math::addExact);
        }
        return sums;
    }
}
