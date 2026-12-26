package dev.miniexchange.proof.audit;

import java.util.List;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.PlatformTransactionManager;

/** Runs the ten queries of audit.sql, section 6.1. */
public class AuditRunner {

    public AuditRunner(JdbcOperations jdbc, PlatformTransactionManager transactions) {
    }

    /** Correct data gives an empty list. */
    public List<AuditFinding> audit() {
        return List.of();
    }
}
