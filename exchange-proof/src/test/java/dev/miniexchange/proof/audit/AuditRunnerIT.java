package dev.miniexchange.proof.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.list;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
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

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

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

    /** I4 is the first query that reads the orders. It waits for the lock, so the error comes after I1 to I3. */
    @Test
    void should_not_see_a_change_when_it_is_committed_between_two_queries() {
        CompletableFuture<List<AuditFinding>> running = new TransactionTemplate(transactions).execute(status -> {
            jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = 0");
            jdbc.execute("LOCK TABLE orders");
            CompletableFuture<List<AuditFinding>> waiting = CompletableFuture.supplyAsync(audit::audit);
            awaitUntilItReadsTheOrders(waiting);
            jdbc.update("UPDATE engine_partition SET last_seq = 1 WHERE partition_id = 0");
            return waiting;
        });

        assertThat(running).succeedsWithin(HANG_LIMIT).asInstanceOf(list(AuditFinding.class)).isEmpty();
        assertThat(audit.audit()).containsExactly(new AuditFinding("I9", "partition 0"));
    }

    @Test
    void should_change_nothing_when_a_query_of_the_file_writes() {
        AuditRunner writer = runner(number -> number == 3
                ? "UPDATE engine_partition SET last_seq = 1 RETURNING 'partition ' || partition_id AS detail;"
                : "SELECT 'row' AS detail WHERE false;");

        assertThatThrownBy(writer::audit).isInstanceOf(DataAccessException.class)
                .hasMessageContaining("cannot execute UPDATE in a read-only transaction");

        assertThat(jdbc.queryForList("SELECT last_seq FROM engine_partition", Long.class)).containsOnly(0L);
    }

    /** Awaitility asks in a thread of its own, so on a connection outside of the transaction with the lock. */
    private void awaitUntilItReadsTheOrders(CompletableFuture<?> waiting) {
        await().atMost(HANG_LIMIT).pollInterval(Duration.ofMillis(5))
                .failFast("the audit did not wait for the lock", waiting::isDone)
                .until(() -> jdbc.queryForObject("SELECT count(*) FROM pg_locks "
                        + "WHERE NOT granted AND relation = 'orders'::regclass", Long.class) == 1);
    }

    private AuditRunner runner(IntFunction<String> sqlOfNumber) {
        String file = IntStream.rangeClosed(1, 10)
                .mapToObj(number -> "-- I" + number + " Rule.\n" + sqlOfNumber.apply(number) + "\n")
                .collect(Collectors.joining());
        return new AuditRunner(new JdbcTemplate(database), transactions, file);
    }
}
