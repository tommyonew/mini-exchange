package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Posting;
import java.util.HashMap;
import java.util.Map;

/** Adds up postings and nothing else. It does not know what a trade, a hold or a release is. */
final class SimpleLedger {

    private static final long EXTERNAL = 0;

    private final Map<Key, Long> balances = new HashMap<>();

    void apply(Posting posting) {
        posting.lines().forEach(line ->
                balances.merge(new Key(line.accountId(), line.asset(), line.bucket()), line.amount(), Math::addExact));
    }

    long balance(long accountId, String asset, Bucket bucket) {
        return balances.getOrDefault(new Key(accountId, asset, bucket), 0L);
    }

    /** What all accounts except EXTERNAL own together, for each asset. */
    Map<String, Long> totals() {
        Map<String, Long> totals = new HashMap<>();
        balances.forEach((key, amount) -> {
            if (key.accountId() != EXTERNAL) {
                totals.merge(key.asset(), amount, Math::addExact);
            }
        });
        return totals;
    }

    /** Only EXTERNAL may go below zero, so this must always be empty. */
    Map<Key, Long> belowZero() {
        Map<Key, Long> belowZero = new HashMap<>();
        balances.forEach((key, amount) -> {
            if (key.accountId() != EXTERNAL && amount < 0) {
                belowZero.put(key, amount);
            }
        });
        return belowZero;
    }

    record Key(long accountId, String asset, Bucket bucket) {
    }
}
