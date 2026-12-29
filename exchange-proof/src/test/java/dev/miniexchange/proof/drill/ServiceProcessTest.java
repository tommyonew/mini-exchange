package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.io.File;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Every end of the service that is not the crash must make a round red. The services of this test look for PostgreSQL
 * on a port where nothing listens. So each of them ends by itself after some seconds, with the exit code 1.
 */
@Timeout(180)
class ServiceProcessTest {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final String NO_DATABASE = "--spring.datasource.url=jdbc:postgresql://127.0.0.1:1/none";

    @TempDir
    private Path folder;

    private Path log;
    private ServiceProcess service;

    @BeforeEach
    void startWithoutDatabase() throws Exception {
        log = folder.resolve("service.log");
        service = ServiceProcess.start(log, NO_DATABASE);
    }

    @AfterEach
    void stop() throws Exception {
        service.close();
    }

    @Test
    void should_say_the_exit_code_and_the_log_when_the_service_dies_before_it_is_ready() {
        assertThatThrownBy(service::awaitReady).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not ready").hasMessageContaining("exit code 1,")
                .hasMessageContaining(log.toString());
        assertThat(log).content().contains("Connection to 127.0.0.1:1 refused");
    }

    @Test
    void should_report_no_crash_when_the_service_ends_in_another_way() {
        assertThatThrownBy(() -> service.awaitCrash(Point.K2, LIMIT)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No crash at K2").hasMessageContaining("exit code 1,");
    }

    /** A kill from outside also gives 137. So only the line in the log proves the crash. */
    @Test
    void should_report_no_crash_when_somebody_else_killed_the_service() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            startOneThatStays(silent);

            service.close();

            assertThatThrownBy(() -> service.awaitCrash(Point.K2, LIMIT)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No crash at K2").hasMessageContaining("exit code 137,");
        }
    }

    @Test
    void should_report_no_crash_when_the_service_goes_on() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            startOneThatStays(silent);

            assertThatThrownBy(() -> service.awaitCrash(Point.K2, Duration.ofMillis(1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No crash at K2").hasMessageContaining("it runs");
        }
    }

    @Test
    void should_die_by_the_signal_when_it_is_killed() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            startOneThatStays(silent);

            service.kill();

            assertThat(service.toString()).startsWith("exit code 137,");
        }
    }

    /** Then the kill has proved nothing, and its round must not go on. */
    @Test
    void should_refuse_the_kill_when_the_service_has_ended_by_itself() throws Exception {
        assertThat(service.diesWithin(LIMIT)).isTrue();

        assertThatThrownBy(() -> service.kill()).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has ended before the kill").hasMessageContaining("exit code 1,");
    }

    /** A service must live through the failure of a container. */
    @Test
    void should_say_that_the_service_has_ended_when_it_had_to_go_on() {
        assertThatThrownBy(() -> service.runFor(LIMIT)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has ended by itself").hasMessageContaining("exit code 1,");
    }

    @Test
    void should_leave_no_process_behind_when_closed() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            startOneThatStays(silent);
            List<ProcessHandle> started = awaitServices();
            assertThat(started).hasSize(1);

            service.close();

            assertThat(started.get(0).isAlive()).isFalse();
        }
    }

    /** The last line is not from the sweeper. */
    @Test
    void should_add_up_the_commands_that_the_sweeper_has_sent_again() throws Exception {
        assertThat(service.diesWithin(LIMIT)).isTrue();
        Files.writeString(log, """
                INFO SweeperScheduler : The sweeper has marked 121 commands as unsent, because they had no effect yet
                INFO SweeperScheduler : The sweeper has marked 9 commands as unsent, because they had no effect yet
                INFO RelayOutboxService : Kafka has confirmed the outbox rows [17, 18]
                """, StandardOpenOption.APPEND);

        assertThat(service.commandsSentAgain()).isEqualTo(130);
    }

    /** A kill can come while the service writes the number. Then nobody knows it, and the report is still written. */
    @Test
    void should_leave_out_a_number_of_the_sweeper_that_is_only_half_written() throws Exception {
        assertThat(service.diesWithin(LIMIT)).isTrue();
        Files.writeString(log, "INFO SweeperScheduler : The sweeper has marked 12", StandardOpenOption.APPEND);

        assertThatCode(() -> assertThat(service.commandsSentAgain()).isZero()).doesNotThrowAnyException();
    }

    /** Spring would find ExchangeSteps and every other component of the tests, and add them to the service. */
    @Test
    void should_start_the_service_without_the_classes_of_the_tests() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            startOneThatStays(silent);

            assertThat(awaitServices()).singleElement().satisfies(process -> assertThat(classPath(process))
                    .anyMatch(entry -> entry.contains("exchange-proof"))
                    .noneMatch(entry -> entry.contains("test-classes") || entry.endsWith("-tests.jar")));
        }
    }

    /** The empty input stands for a drill whose JVM was killed: then its end of the pipe is closed. */
    @Test
    void should_end_by_itself_when_the_drill_is_gone() throws Exception {
        Process orphan = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), DrillApplication.class.getName(), NO_DATABASE)
                .redirectInput(new File("/dev/null")).redirectErrorStream(true)
                .redirectOutput(folder.resolve("orphan.log").toFile()).start();
        try {
            assertThat(orphan.waitFor(60, TimeUnit.SECONDS)).isTrue();
            assertThat(orphan.exitValue()).isEqualTo(3);
        } finally {
            orphan.destroyForcibly();
        }
    }

    /**
     * The service without a database lives for about three seconds. On a busy machine, a test can look later than that.
     * This one gets a connection to PostgreSQL and no answer, and it waits for ten minutes.
     */
    private void startOneThatStays(ServerSocket silent) throws Exception {
        service.close();
        service = ServiceProcess.start(log, "--spring.datasource.url=jdbc:postgresql://127.0.0.1:"
                + silent.getLocalPort() + "/none", "--spring.datasource.hikari.connection-timeout=600000");
    }

    /** For some milliseconds after its start, macOS can show a process without its arguments. */
    private static List<ProcessHandle> awaitServices() {
        return await("the arguments of the service").atMost(LIMIT)
                .until(ServiceProcessTest::services, found -> !found.isEmpty());
    }

    private static List<ProcessHandle> services() {
        return ProcessHandle.current().children().filter(child -> arguments(child)
                .anyMatch(DrillApplication.class.getName()::equals)).toList();
    }

    private static List<String> classPath(ProcessHandle process) {
        List<String> arguments = arguments(process).toList();
        return List.of(arguments.get(arguments.indexOf("-cp") + 1).split(File.pathSeparator));
    }

    private static Stream<String> arguments(ProcessHandle process) {
        return process.info().arguments().stream().flatMap(Stream::of);
    }
}
