package dev.miniexchange.proof.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.support.IntegrationTest;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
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

    @Test
    void should_return_the_findings_in_the_order_of_the_file() {
        assertThat(runner(number -> "SELECT 'row' AS detail;").audit())
                .extracting(AuditFinding::queryId)
                .containsExactly("I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "I9", "I10");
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

    @ParameterizedTest
    @ValueSource(strings = {"", "SELECT 'row' AS detail WHERE false; SELECT 'row' AS detail WHERE false;"})
    void should_fail_when_an_id_has_no_query_or_two_queries(String sql) {
        AuditRunner wrongFile = runner(number -> number == 7 ? sql : "SELECT 'row' AS detail WHERE false;");

        assertThatThrownBy(wrongFile::audit).isInstanceOf(DataAccessException.class).hasMessageContaining("-- I7");
    }

    private AuditRunner runner(IntFunction<String> sqlOfNumber) {
        String file = IntStream.rangeClosed(1, 10)
                .mapToObj(number -> "-- I" + number + " Rule.\n" + sqlOfNumber.apply(number) + "\n")
                .collect(Collectors.joining());
        return new AuditRunner(new JdbcTemplate(database), transactions, file);
    }
}
