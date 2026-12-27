package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A service that stands still, as in drill P4. It cannot notice the end of its drill, so nobody else would ever end it.
 * The services of this test get a connection to PostgreSQL and no answer. So they stay until somebody ends them.
 */
@Timeout(180)
class PausedServiceTest {

    private static final long LIMIT = 60;

    @TempDir
    private Path folder;

    private ServerSocket silent;
    private ServiceProcess service;
    private ProcessHandle process;

    @BeforeEach
    void start() throws Exception {
        silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        service = startSilently(folder.resolve("service.log"), silent.getLocalPort());
        process = ProcessHandle.of(service.pid()).orElseThrow();
    }

    @AfterEach
    void stop() throws Exception {
        process.destroyForcibly();
        service.close();
        silent.close();
    }

    private static ServiceProcess startSilently(Path log, int port) throws IOException {
        return ServiceProcess.start(log, "--spring.datasource.url=jdbc:postgresql://127.0.0.1:" + port + "/none",
                "--spring.datasource.hikari.connection-timeout=600000");
    }

    @Test
    void should_stand_still_when_it_is_paused() throws Exception {
        assertThat(service.state()).doesNotStartWith("T");

        service.pause();

        assertThat(service.state()).startsWith("T");
        assertThat(process.isAlive()).isTrue();
    }

    @Test
    void should_go_on_as_the_same_process_when_it_wakes_up() throws Exception {
        service.pause();

        service.wakeUp();

        assertThat(service.state()).isNotEmpty().doesNotStartWith("T");
        assertThat(process.isAlive()).isTrue();
    }

    /** The same drill can pause a service more than once. */
    @Test
    void should_stand_still_again_when_it_is_paused_after_the_wake_up() throws Exception {
        service.pause();
        service.wakeUp();

        service.pause();

        assertThat(service.state()).startsWith("T");
    }

    /** Otherwise the drill would go on without its first service, and say nothing. */
    @Test
    void should_refuse_the_wake_up_when_the_service_is_dead() throws Exception {
        service.pause();
        process.destroyForcibly();
        process.onExit().get(LIMIT, TimeUnit.SECONDS);

        assertThatThrownBy(service::wakeUp).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not woken").hasMessageContaining("exit code 137,");
    }

    /** So a drill must not end it like this, and a user who finds one that was left must know it. */
    /** The start of the script takes some time. In this time, the service still does its work. */
    @Test
    void should_still_run_when_the_drill_looks_just_before_the_pause() throws Exception {
        List<String> states = new ArrayList<>();
        service.pause(() -> states.add(service.state()));

        assertThat(states).singleElement().asString().isNotEmpty().doesNotStartWith("T");
        assertThat(service.state()).startsWith("T");
    }

    @Test
    void should_ignore_a_normal_kill_when_it_is_paused() throws Exception {
        awaitFirstLine();
        service.pause();

        assertThat(process.destroy()).isTrue();

        assertThatThrownBy(() -> process.onExit().get(3, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
        assertThat(service.state()).startsWith("T");
    }

    @Test
    void should_be_dead_after_the_close_when_it_is_paused() throws Exception {
        awaitFirstLine();
        service.pause();

        assertThat(CompletableFuture.runAsync(this::closeService)).succeedsWithin(Duration.ofSeconds(LIMIT));

        assertThat(service.toString()).startsWith("exit code 137,");
    }

    /** From then on, Java catches the normal signal. Before that, macOS ends even a paused process with it. */
    private void awaitFirstLine() {
        await("the first line of the log").atMost(Duration.ofSeconds(LIMIT))
                .until(() -> !service.findLines("Starting DrillApplication").isEmpty());
    }

    private void closeService() {
        try {
            service.close();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The drill below ends without a close, as after a kill -9 of its JVM. */
    @Test
    void should_die_with_the_drill_when_it_is_paused() throws Exception {
        Path pid = folder.resolve("pid");
        Process drill = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), KilledDrill.class.getName(), folder.toString(),
                String.valueOf(silent.getLocalPort())).redirectErrorStream(true)
                .redirectOutput(folder.resolve("drill.log").toFile()).start();
        assertThat(drill.waitFor(LIMIT, TimeUnit.SECONDS)).isTrue();
        assertThat(drill.exitValue()).isEqualTo(KilledDrill.HALTED);

        ProcessHandle.of(Long.parseLong(Files.readString(pid))).ifPresent(left -> {
            try {
                assertThat(left.onExit()).as("the end of the paused service").succeedsWithin(Duration.ofSeconds(LIMIT));
            } finally {
                left.destroyForcibly();
            }
        });
    }

    static final class KilledDrill {

        static final int HALTED = 9;

        private KilledDrill() {
        }

        public static void main(String[] arguments) throws Exception {
            Path folder = Path.of(arguments[0]);
            ServiceProcess service = startSilently(folder.resolve("left.log"), Integer.parseInt(arguments[1]));
            Files.writeString(folder.resolve("pid"), String.valueOf(service.pid()));
            service.pause();
            Runtime.getRuntime().halt(HALTED);
        }
    }

    @Test
    void should_have_a_port_of_its_own_when_it_is_the_second_service() throws Exception {
        try (ServiceProcess second = ServiceProcess.startSecond(folder.resolve("second.log"))) {
            assertThat(service.address()).hasToString("http://127.0.0.1:8080");
            assertThat(second.address()).hasToString("http://127.0.0.1:8081");
            assertThat(ProcessHandle.of(second.pid()).orElseThrow().info().arguments().orElseThrow())
                    .contains("--server.port=8081");
        }
    }
}
