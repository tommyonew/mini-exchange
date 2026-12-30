package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import dev.miniexchange.proof.drill.EpochProofs.Settled;
import dev.miniexchange.proof.drill.ServiceLog.Engine;
import dev.miniexchange.proof.drill.ServiceLog.Refusal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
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

    private static final String TWO_EPOCHS = """
            2026-12-28T03:19:45.900+07:00  INFO 77 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 has a new engine in epoch 1: 0 live orders, 9 ms
            2026-12-28T03:19:45.950+07:00  INFO 77 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 settled a batch in epoch 1: [PLACE:7], BatchOutcome[processed=1, trades=0, duplicates=0, \
            tooEarly=0]
            2026-12-28T03:20:07.100+07:00  INFO 77 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 has a new engine in epoch 3: 12 live orders, 9 ms
            2026-12-28T03:20:07.200+07:00  INFO 77 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 settled a batch in epoch 3: [PLACE:9, CANCEL:7], BatchOutcome[processed=2, trades=0, \
            duplicates=0, tooEarly=0]
            """;
    /** One command is settled here. The others are duplicates, and the line names them too. */
    private static final String BATCH = """
            2026-12-28T03:20:%s+07:00  INFO 77 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 settled a batch in epoch %d: [%s], BatchOutcome[processed=1, trades=0, duplicates=%d, \
            tooEarly=0]
            """;
    private static final String SECOND_ENGINE = """
            2026-12-28T03:19:58.700+07:00  INFO 78 --- [rder-consumer-4] d.m.a.service.RunEngineService           : \
            Partition 3 has a new engine in epoch 2: 12 live orders, 9 ms
            """;
    private static final String LATE_ORDER = """
            2026-12-28T03:20:%s+07:00  INFO 77 --- [0.1-8080-exec-6] d.m.a.service.PlaceOrderService          : \
            Order %d of account 9 with client id s2-c0-18 is accepted: SELL 98 ZETA at 9950
            """;

    @TempDir
    private Path folder;

    private Path log;
    private ServiceLog entries;
    private Path secondLog;
    private ServiceLog secondEntries;

    @BeforeEach
    void endTheServices() throws Exception {
        log = folder.resolve("service.log");
        entries = readLogOfDeadService(log);
        secondLog = folder.resolve("service-2.log");
        secondEntries = readLogOfDeadService(secondLog);
    }

    /** The service is dead at once. So only the test writes into its log. */
    private static ServiceLog readLogOfDeadService(Path log) throws Exception {
        try (ServiceProcess service = ServiceProcess.start(log)) {
            return new ServiceLog(service);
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

    /** The log cuts its times to milliseconds. So an entry can look a bit older than the wake-up that it came after. */
    @Test
    void should_count_the_millisecond_of_the_wake_up_as_after_it() throws Exception {
        Instant woken = Instant.parse("2026-12-27T20:20:06.100400Z");
        Files.writeString(log, FENCED.formatted("06.100"));

        assertThat(entries.findRefusals(woken)).containsOnlyKeys(0);
        assertThat(entries.countEntriesBetween(PAUSED, woken)).isZero();
    }

    @Test
    void should_count_the_millisecond_of_the_pause_as_before_it() throws Exception {
        Files.writeString(log, FENCED.formatted("05.900") + FENCED.formatted("05.901"));

        assertThat(entries.countEntriesBetween(Instant.parse("2026-12-27T20:20:05.900400Z"), WOKEN)).isEqualTo(1);
    }

    /** Here the timeout hit a request of a client, or an older batch, and nobody knows why the batch failed. */
    @Test
    void should_not_take_another_error_for_a_refusal() throws Exception {
        Files.writeString(log, TIMEOUT.formatted(3) + NO_ROLLBACK);

        assertThat(entries.findRefusals(WOKEN)).isEmpty();
    }

    @Test
    void should_find_each_engine_with_its_epoch() throws Exception {
        Files.writeString(log, TWO_EPOCHS);

        assertThat(entries.findEngines()).containsExactly(
                new Engine(3, 1, OffsetDateTime.parse("2026-12-28T03:19:45.900+07:00")),
                new Engine(3, 3, OffsetDateTime.parse("2026-12-28T03:20:07.100+07:00")));
    }

    @Test
    void should_find_the_epoch_that_settled_each_command() throws Exception {
        Files.writeString(log, TWO_EPOCHS);

        assertThat(ServiceLog.findEpochs(entries)).containsOnly(entry("PLACE:7", 1L), entry("PLACE:9", 3L),
                entry("CANCEL:7", 3L));
    }

    /** Without the epoch check. Kafka gives the command also to the second service, next to a new one. */
    @Test
    void should_find_the_old_epoch_when_a_newer_batch_names_a_late_command_again() throws Exception {
        Files.writeString(log, BATCH.formatted("06.200", 1, "PLACE:20", 0));
        Files.writeString(secondLog, SECOND_ENGINE + BATCH.formatted("06.300", 2, "PLACE:20, PLACE:21", 1));

        assertThat(ServiceLog.findEpochs(entries, secondEntries))
                .containsOnly(entry("PLACE:20", 1L), entry("PLACE:21", 2L));
    }

    @Test
    void should_count_the_late_command_when_a_newer_batch_names_it_again() throws Exception {
        Files.writeString(log, BATCH.formatted("06.200", 1, "PLACE:20", 0));
        Files.writeString(secondLog, SECOND_ENGINE + BATCH.formatted("06.300", 2, "PLACE:20, PLACE:21", 1));

        long epoch = ServiceLog.findEpochs(entries, secondEntries).get("PLACE:20");

        assertThat(EpochProofs.countLate(List.of(new Settled(epoch, Instant.parse("2026-12-27T20:20:06.198Z"))),
                secondEntries.findEngines())).isEqualTo(1);
    }

    /** The first service has got its partition back in epoch 3. */
    @Test
    void should_find_the_old_epoch_when_the_same_service_names_a_command_again() throws Exception {
        Files.writeString(log, BATCH.formatted("06.200", 1, "PLACE:20", 0)
                + BATCH.formatted("06.300", 3, "PLACE:20, PLACE:21", 1));

        assertThat(ServiceLog.findEpochs(entries)).containsOnly(entry("PLACE:20", 1L), entry("PLACE:21", 3L));
    }

    /** Without the epoch check, also the old engine can get a command again. Then its lower epoch says nothing. */
    @Test
    void should_find_the_newer_epoch_when_a_batch_of_the_old_engine_names_the_command_again() throws Exception {
        Files.writeString(log, BATCH.formatted("06.200", 3, "PLACE:20", 0));
        Files.writeString(secondLog, SECOND_ENGINE + BATCH.formatted("06.300", 2, "PLACE:20, PLACE:21", 1));

        assertThat(ServiceLog.findEpochs(entries, secondEntries))
                .containsOnly(entry("PLACE:20", 3L), entry("PLACE:21", 2L));
    }

    /** Each service has its own log. So only the times tell which line is the first one. */
    @Test
    void should_find_the_epoch_of_the_second_service_when_its_line_is_older() throws Exception {
        Files.writeString(log, BATCH.formatted("06.300", 3, "PLACE:20, PLACE:21", 1));
        Files.writeString(secondLog, SECOND_ENGINE + BATCH.formatted("06.200", 2, "PLACE:20", 0));

        assertThat(ServiceLog.findEpochs(entries, secondEntries))
                .containsOnly(entry("PLACE:20", 2L), entry("PLACE:21", 3L));
    }

    /** The service writes this line before the commit. So only the database knows whether the order is stored. */
    @Test
    void should_find_the_orders_that_the_service_wanted_to_store_after_the_wake_up() throws Exception {
        Files.writeString(log, LATE_ORDER.formatted("05.900", 164) + LATE_ORDER.formatted("06.100", 165));

        assertThat(entries.findOrders(WOKEN)).containsExactly(165L);
    }

    /** The lines of a stack trace have no time of their own. */
    @Test
    void should_count_the_entries_of_the_pause() throws Exception {
        Files.writeString(log, FENCED.formatted("05.999") + FENCED.formatted("06.001") + TIMEOUT.formatted(2));

        assertThat(entries.countEntriesBetween(PAUSED, WOKEN)).isEqualTo(1);
    }
}
