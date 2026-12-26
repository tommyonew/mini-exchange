package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A drill removes what it created, and nothing else. The two containers of this test only sleep. They have a project of
 * their own and no ports, so it does not matter whether the ones of compose.yaml run.
 */
@Timeout(120)
class InfrastructureCleanupDrill {

    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final String PROJECT = "mini-exchange-cleanup";

    /** Compose creates the first container at once. For the second one it waits for the script. */
    private static final String FILE = """
            name: %s
            services:
              postgres: &container
                image: postgres:16.16
                command: sleep 600
                stop_grace_period: 0s
              kafka:
                <<: *container
                depends_on: [slow]
              slow:
                provider:
                  type: %s
            """;
    private static final String SCRIPT = """
            #!/bin/sh
            case "$*" in *" up "*) "${0%%/*}/sleep" %d ;; esac
            """;

    @TempDir
    private Path folder;

    @AfterEach
    void removeEverything() throws Exception {
        commands().forEach(ProcessHandle::destroyForcibly);
        docker("compose", "--file", folder.resolve("compose.yaml").toString(), "down", "--volumes");
    }

    @Test
    void should_leave_no_container_and_no_command_when_the_start_takes_too_long() throws Exception {
        Path file = writeFileThatNeeds(Duration.ofSeconds(60));

        assertThatThrownBy(() -> new Infrastructure(file, LIMIT)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("up, --detach, --wait");

        assertThat(containers()).as("containers").isEmpty();
        assertThat(commands()).as("commands that still run").isEmpty();
    }

    /** The start goes on without the JVM. After the removal, it would create the second container. */
    @Test
    void should_leave_no_container_when_the_drill_is_killed_during_the_start() throws Exception {
        Path file = writeFileThatNeeds(Duration.ofSeconds(4));
        Process drill = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), Starter.class.getName(), file.toString())
                .redirectOutput(Redirect.DISCARD).redirectError(Redirect.DISCARD).start();
        await("the first container").atMost(Duration.ofSeconds(30)).until(() -> containers().size() == 1);

        drill.destroyForcibly();

        await("the end of all commands").atMost(Duration.ofSeconds(30)).until(() -> commands().isEmpty());
        assertThat(containers()).isEmpty();
    }

    /** The JVM of a drill that has not got further than its first line. */
    static class Starter {

        public static void main(String[] file) throws Exception {
            new Infrastructure(Path.of(file[0]), Duration.ofMinutes(1));
        }
    }

    /** Its data can be the only trace of an error. */
    @Test
    void should_keep_a_container_that_was_stopped_when_the_drill_began() throws Exception {
        Path file = writeFileThatNeeds(Duration.ZERO);
        docker("compose", "--file", file.toString(), "up", "--detach", "postgres");
        docker("compose", "--file", file.toString(), "stop");
        List<String> stopped = containers();
        assertThat(stopped).hasSize(1);

        new Infrastructure(file, LIMIT).close();

        assertThat(containers()).isEqualTo(stopped);
    }

    private Path writeFileThatNeeds(Duration time) throws IOException {
        Files.createSymbolicLink(folder.resolve("sleep"), Path.of("/bin/sleep"));
        Path script = Files.writeString(folder.resolve("slow.sh"), SCRIPT.formatted(time.toSeconds()));
        assertThat(script.toFile().setExecutable(true)).isTrue();
        return Files.writeString(folder.resolve("compose.yaml"), FILE.formatted(PROJECT, script));
    }

    /** The ids, also of containers that do not run. */
    private static List<String> containers() throws Exception {
        return docker("ps", "--all", "--quiet", "--filter", "label=com.docker.compose.project=" + PROJECT);
    }

    /** Every process with a file of this test: docker, its child compose, the script, and the sleep of the script. */
    private List<ProcessHandle> commands() {
        return ProcessHandle.allProcesses().filter(process -> Stream.concat(process.info().command().stream(),
                        process.info().arguments().stream().flatMap(Stream::of))
                .anyMatch(word -> word.contains(folder.toString()))).toList();
    }

    private static List<String> docker(String... arguments) throws Exception {
        Process process = new ProcessBuilder(Stream.concat(Stream.of("docker"), Stream.of(arguments)).toList())
                .redirectError(Redirect.DISCARD).start();
        List<String> lines =
                new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).lines().toList();
        assertThat(process.waitFor()).isZero();
        return lines;
    }
}
