package dev.miniexchange.proof.audit;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.support.IntegrationTest;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The runner with plain JDBC objects, as a caller outside of Spring makes them. An empty exchange is clean. */
class AuditRunnerIT extends IntegrationTest {

    @Autowired
    private DataSource database;

    private PlatformTransactionManager transactions;
    private AuditRunner audit;

    @BeforeEach
    void startWithoutSpring() {
        transactions = new JdbcTransactionManager(database);
        audit = new AuditRunner(new JdbcTemplate(database), transactions);
    }

    /** Only I9 reads the outbox. */
    @Test
    void should_fail_when_one_query_fails() {
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            status.setRollbackOnly();
            jdbc.execute("ALTER TABLE outbox RENAME TO outbox_of_another_version");

            assertThatThrownBy(audit::audit).isInstanceOf(BadSqlGrammarException.class).hasMessageContaining("-- I9");
        });
    }
}
