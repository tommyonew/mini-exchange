package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.PostingLine;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** The only writer of the ledger and the balances (section 4.3). */
@Repository
@RequiredArgsConstructor
public class LedgerJdbcRepository implements PostLedgerPort {

    private static final String INSERT_TRANSACTIONS = """
            -- 1. One row for each posting. A second copy of a reference fails here.
            INSERT INTO ledger_txn (ref, kind, created_at)
            SELECT t.ref, t.kind, :now FROM unnest(:refs::text[], :kinds::text[]) AS t(ref, kind);
            """;

    private static final String INSERT_LINES = """
            -- 2. The lines. The trigger refuses a posting that does not add up to zero.
            INSERT INTO ledger_entry (txn_ref, line_no, account_id, asset, bucket, amount)
            SELECT l.txn_ref, l.line_no, l.account_id, l.asset, l.bucket, l.amount
            FROM unnest(:lineRefs::text[], :lineNos::int[], :lineAccounts::bigint[], :lineAssets::text[],
                        :lineBuckets::text[], :lineAmounts::bigint[])
              AS l(txn_ref, line_no, account_id, asset, bucket, amount);
            """;

    private static final String CREATE_MISSING_BALANCES = """
            -- 3. Make sure that every balance row exists.
            INSERT INTO balance (account_id, asset)
            SELECT d.account_id, d.asset FROM unnest(:accounts::bigint[], :assets::text[]) AS d(account_id, asset)
            ORDER BY d.account_id, d.asset
            ON CONFLICT DO NOTHING;
            """;

    private static final String LOCK_BALANCES = """
            -- 4. Lock the rows in one fixed order. Otherwise two transactions can wait for each other forever.
            SELECT 1 FROM balance b
            JOIN unnest(:accounts::bigint[], :assets::text[]) AS d(account_id, asset)
              ON b.account_id = d.account_id AND b.asset = d.asset
            ORDER BY b.account_id, b.asset
            FOR UPDATE OF b;
            """;

    private static final String CHANGE_BALANCES = """
            -- 5. Change the balances, but only where nothing goes below zero.
            UPDATE balance b
            SET available = b.available + d.available, held = b.held + d.held
            FROM unnest(:accounts::bigint[], :assets::text[], :availableChanges::bigint[], :heldChanges::bigint[])
              AS d(account_id, asset, available, held)
            WHERE b.account_id = d.account_id AND b.asset = d.asset
              AND (b.account_id = 0 OR (b.available + d.available >= 0 AND b.held + d.held >= 0));
            """;

    private final NamedParameterJdbcTemplate jdbc;

    @Override
    public void post(List<Posting> postings, Instant at) {
        requireTransaction();
        insertTransactions(postings, at);
        insertLines(postings);
        changeBalances(addUpChanges(postings));
    }

    /** Without a transaction, each statement would commit alone, and half a posting could be stored. */
    private static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalTransactionStateException("The ledger is written only inside a transaction");
        }
    }

    private void insertTransactions(List<Posting> postings, Instant at) {
        jdbc.update(INSERT_TRANSACTIONS, Map.of(
                "refs", texts(postings, Posting::ref),
                "kinds", texts(postings, posting -> posting.kind().name()),
                "now", Timestamp.from(at)));
    }

    private void insertLines(List<Posting> postings) {
        List<NumberedLine> lines = numberLines(postings);
        jdbc.update(INSERT_LINES, Map.of(
                "lineRefs", texts(lines, NumberedLine::ref),
                "lineNos", numbers(lines, NumberedLine::number),
                "lineAccounts", numbers(lines, line -> line.content().accountId()),
                "lineAssets", texts(lines, line -> line.content().asset()),
                "lineBuckets", texts(lines, line -> line.content().bucket().name()),
                "lineAmounts", numbers(lines, line -> line.content().amount())));
    }

    private void changeBalances(Map<BalanceKey, BalanceChange> changes) {
        Map<String, Object> pairs = Map.of(
                "accounts", numbers(changes.keySet(), BalanceKey::accountId),
                "assets", texts(changes.keySet(), BalanceKey::asset),
                "availableChanges", numbers(changes.values(), BalanceChange::available),
                "heldChanges", numbers(changes.values(), BalanceChange::held));
        jdbc.update(CREATE_MISSING_BALANCES, pairs);
        jdbc.query(LOCK_BALANCES, pairs, row -> { });
        int changedRows = jdbc.update(CHANGE_BALANCES, pairs);
        if (changedRows < changes.size()) {
            throw new InsufficientFundsException("Not enough available cash or shares");
        }
    }

    /** The lines of each posting count from 1. */
    private static List<NumberedLine> numberLines(List<Posting> postings) {
        List<NumberedLine> numbered = new ArrayList<>();
        for (Posting posting : postings) {
            int number = 1;
            for (PostingLine line : posting.lines()) {
                numbered.add(new NumberedLine(posting.ref(), number++, line));
            }
        }
        return numbered;
    }

    private static Map<BalanceKey, BalanceChange> addUpChanges(List<Posting> postings) {
        Map<BalanceKey, BalanceChange> changes = new LinkedHashMap<>();
        for (Posting posting : postings) {
            for (PostingLine line : posting.lines()) {
                changes.merge(new BalanceKey(line.accountId(), line.asset()), BalanceChange.of(line),
                        BalanceChange::plus);
            }
        }
        return changes;
    }

    private static <T> String[] texts(Collection<T> rows, Function<T, String> column) {
        return rows.stream().map(column).toArray(String[]::new);
    }

    private static <T> Long[] numbers(Collection<T> rows, ToLongFunction<T> column) {
        return rows.stream().mapToLong(column).boxed().toArray(Long[]::new);
    }

    private record NumberedLine(String ref, int number, PostingLine content) { }

    private record BalanceKey(long accountId, String asset) { }

    private record BalanceChange(long available, long held) {

        static BalanceChange of(PostingLine line) {
            return line.bucket() == Bucket.AVAILABLE
                    ? new BalanceChange(line.amount(), 0)
                    : new BalanceChange(0, line.amount());
        }

        BalanceChange plus(BalanceChange other) {
            return new BalanceChange(Math.addExact(available, other.available), Math.addExact(held, other.held));
        }
    }
}
