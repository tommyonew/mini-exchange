package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.drill.ServiceLog.Refusal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The entries are cut from the log of a real drill P4. The first service was paused from 20:19:46 to 20:20:06. */
class ServiceLogTest {

    private static final Instant PAUSED = Instant.parse("2026-12-27T20:19:46Z");
    private static final Instant WOKEN = Instant.parse("2026-12-27T20:20:06Z");

    private static final String FENCED = """
            2026-12-28T03:20:%s+07:00 ERROR 77 --- [rder-consumer-1] d.m.a.in.event.OrderCommandConsumer      : \
            order-command-0 stands still at offset 19, and its batch comes again every second

            dev.miniexchange.domain.exception.PartitionFencedException: Epoch 1 of partition 0 is over, because \
            another engine took the partition
            \tat dev.miniexchange.application.service.SettleBatchService.fenced(SettleBatchService.java:82)
            """;
    private static final String TIMEOUT = """
            2026-12-28T03:20:06.348+07:00 ERROR 77 --- [rder-consumer-%d] o.s.t.i.TransactionInterceptor           : \
            Application exception overridden by rollback exception

            org.springframework.jdbc.UncategorizedSQLException: PreparedStatementCallback; SQL state [25P03]
            Caused by: org.postgresql.util.PSQLException: FATAL: terminating connection due to idle-in-transaction \
            timeout
            """;
    private static final String NO_ROLLBACK = """
            2026-12-28T03:20:06.350+07:00 ERROR 77 --- [rder-consumer-2] d.m.a.in.event.OrderCommandConsumer      : \
            order-command-1 stands still at offset 21, and its batch comes again every second

            org.springframework.orm.jpa.JpaSystemException: Unable to rollback against JDBC Connection
            """;

    @TempDir
    private Path folder;

    private Path log;
    private ServiceLog entries;

    /** The service is dead at once. So only the test writes into its log. */
    @BeforeEach
    void endTheService() throws Exception {
        log = folder.resolve("service.log");
        try (ServiceProcess service = ServiceProcess.start(log)) {
            entries = new ServiceLog(service);
        }
    }

    @Test
    void should_find_the_old_epoch_when_an_engine_was_fenced_after_the_wake_up() throws Exception {
        Files.writeString(log, FENCED.formatted("06.408"));

        assertThat(entries.findRefusals(WOKEN)).containsOnlyKeys(0).containsEntry(0,
                new Refusal(OffsetDateTime.parse("2026-12-28T03:20:06.408+07:00"), "epoch 1 of partition 0 was over"));
    }

    /** The entry of the consumer has only the error of the rollback. The reason is in the entry before it. */
    @Test
    void should_find_the_timeout_when_postgres_had_ended_the_transaction() throws Exception {
        Files.writeString(log, TIMEOUT.formatted(2) + NO_ROLLBACK);

        assertThat(entries.findRefusals(WOKEN)).containsOnlyKeys(1).containsEntry(1,
                new Refusal(OffsetDateTime.parse("2026-12-28T03:20:06.350+07:00"),
                        "PostgreSQL had ended its transaction"));
    }

    @Test
    void should_ignore_a_refusal_from_before_the_wake_up() throws Exception {
        Files.writeString(log, FENCED.formatted("05.999"));

        assertThat(entries.findRefusals(WOKEN)).isEmpty();
        assertThat(entries.findRefusals(PAUSED)).containsOnlyKeys(0);
    }

    /** Here the timeout hit a request of a client, or an older batch, and nobody knows why the batch failed. */
    @Test
    void should_not_take_another_error_for_a_refusal() throws Exception {
        Files.writeString(log, TIMEOUT.formatted(3) + NO_ROLLBACK);

        assertThat(entries.findRefusals(WOKEN)).isEmpty();
    }

    /** The lines of a stack trace have no time of their own. */
    @Test
    void should_count_the_entries_of_the_pause() throws Exception {
        Files.writeString(log, FENCED.formatted("05.999") + FENCED.formatted("06.001") + TIMEOUT.formatted(2));

        assertThat(entries.countEntriesBetween(PAUSED, WOKEN)).isEqualTo(1);
    }
}
