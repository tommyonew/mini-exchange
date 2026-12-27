package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.audit.AuditRunner;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.replay.ReplayCheck;
import java.util.List;
import java.util.function.Supplier;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionException;

/** Step 7 of a round: the audit, the journal checks and the replay. The clients must have ended. */
@RequiredArgsConstructor
final class DrillChecks {

    private final DataSource database;
    private final ClientJournal journal;
    private final DrillReport report;

    /** The journal checks look at the given moment. It is the one after draining, if there was one. */
    void runAll(Database now) {
        proveNothingFound("audit", audit());
        proveNothingFound("journal", checkJournal(now));
        proveNothingFound("replay", replay());
    }

    /** After a round that ended early. An error that nobody expects goes on to the caller, after the other checks. */
    void runPossible() {
        try {
            runIfPossible("audit", this::audit);
        } finally {
            try {
                runIfPossible("journal", () -> checkJournal(Database.read(database)));
            } finally {
                runIfPossible("replay", this::replay);
            }
        }
    }

    /** PostgreSQL can be away, the tables may not exist yet, or a request of a client that failed is still open. */
    private void runIfPossible(String check, Supplier<List<?>> findings) {
        String leftOut = "it broke off";
        try {
            proveNothingFound(check, findings.get());
            leftOut = "";
        } catch (DataAccessException | TransactionException | IllegalStateException e) {
            // An error of PostgreSQL has more lines, with the whole statement.
            leftOut = NestedExceptionUtils.getMostSpecificCause(e).toString().lines().findFirst().orElseThrow();
        } finally {
            if (!leftOut.isEmpty()) {
                report.tell("left out: " + check + ", " + leftOut);
            }
        }
    }

    private List<?> audit() {
        return new AuditRunner(new JdbcTemplate(database), new DataSourceTransactionManager(database)).audit();
    }

    private List<?> checkJournal(Database now) {
        JournalCheck check = new JournalCheck(journal, () -> now);
        if (now.pendingCommands() == 0) {
            return check.checkAfterDraining();
        }
        report.tell("left out: C4 and C5, " + now.pendingCommands() + " commands are pending");
        return check.checkBeforeDraining();
    }

    private List<?> replay() {
        return new ReplayCheck(database).replay();
    }

    private void proveNothingFound(String check, List<?> findings) {
        report.prove(findings.isEmpty(), check + ": " + findings);
    }
}
