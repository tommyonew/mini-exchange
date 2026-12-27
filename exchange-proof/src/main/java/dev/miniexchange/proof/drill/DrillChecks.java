package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.audit.AuditRunner;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.replay.ReplayCheck;
import java.util.List;
import java.util.concurrent.Callable;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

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

    /** After a round that ended early. For example, PostgreSQL can be away, or the tables do not exist yet. */
    void runPossible() {
        runIfPossible("audit", this::audit);
        runIfPossible("journal", () -> checkJournal(Database.read(database)));
        runIfPossible("replay", this::replay);
    }

    private void runIfPossible(String check, Callable<List<?>> findings) {
        try {
            proveNothingFound(check, findings.call());
        } catch (Exception e) {
            // An error of PostgreSQL has more lines, with the whole statement.
            String reason = NestedExceptionUtils.getMostSpecificCause(e).toString();
            report.tell("left out: " + check + ", " + reason.lines().findFirst().orElseThrow());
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
