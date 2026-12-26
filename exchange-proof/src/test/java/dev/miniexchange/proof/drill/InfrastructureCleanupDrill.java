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
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/**
 * A drill removes what it created and ends what it started, and nothing else. The two containers of this test only
 * sleep. They have a project of their own and no ports, so it does not matter whether the ones of compose.yaml run.
 * With a busy disk, Docker needs up to 8 seconds for one command. So only a start that hangs gets a short limit.
 */
@Timeout(300)
@ExtendWith(OutputCaptureExtension.class)
class InfrastructureCleanupDrill {

    private static final Duration LIMIT = Duration.ofMinutes(2);
    private static final Duration TOO_SHORT = Duration.ofSeconds(5);
    private static final String PROJECT = "mini-exchange-cleanup";

    /** Compose recognises its containers by these labels. */
    private static final String LABEL = "com.docker.compose.";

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

    /** It goes on without an error when its sleep is killed. */
    private static final String SCRIPT = """
            #!/bin/sh
            case "$*" in *" up "*) "${0%%/*}/sleep" %d ;; esac
            exit 0
            """;

    /** Longer than the time limit of a test. So a command that is not ended makes the test red, not only slow. */
    private static final Duration HANGS = Duration.ofMinutes(6);

    @TempDir
    private Path folder;

    @AfterEach
    void removeEverything() throws Exception {
        commands("").forEach(ProcessHandle::destroyForcibly);
        for (String container : containers()) {
            docker("rm", "--force", "--volumes", container);
        }
        docker("compose", "--project-name", PROJECT, "down");
        Files.deleteIfExists(folder.resolve("sleep"));
    }

    @Test
    void should_leave_no_container_and_no_command_when_the_start_takes_too_long() throws Exception {
        Path file = writeFile(HANGS);

        assertThatThrownBy(() -> new Infrastructure(file, TOO_SHORT)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("up, --detach, --wait");

        assertThat(containers()).as("containers").isEmpty();
        assertThat(commands("")).as("commands that still run").isEmpty();
    }

    /** A start that went on without the JVM would create the second container when its sleep ends. */
    @Test
    void should_leave_no_container_when_the_drill_is_killed_during_the_start() throws Exception {
        killDrillDuringTheStart(writeFile(HANGS));

        await("the removal").atMost(LIMIT).untilAsserted(() -> assertThat(containers()).isEmpty());
        endScriptAndAwaitCommands();
        assertThat(containers()).isEmpty();
    }

    /** Docker finishes a request also when the command that sent it is dead. Here this test creates the container. */
    @Test
    void should_also_remove_a_container_that_comes_after_the_start_was_ended() throws Exception {
        killDrillDuringTheStart(writeFile(HANGS));
        await("the end of the start").atMost(LIMIT).until(() -> commands(" up --detach").isEmpty());

        docker("create", "--label", LABEL + "project=" + PROJECT, "--label", LABEL + "service=kafka",
                "--label", LABEL + "oneoff=False", "--label", LABEL + "config-hash=late", "postgres:16.16");

        endScriptAndAwaitCommands();
        assertThat(containers()).isEmpty();
    }

    @Test
    void should_leave_no_file_when_the_drill_is_killed_during_the_start() throws Exception {
        killDrillDuringTheStart(writeFile(HANGS));

        assertThat(folder.resolve("temp")).isEmptyDirectory();
    }

    @Test
    void should_not_end_the_same_command_of_somebody_else() throws Exception {
        Path file = writeFile(HANGS);
        Process other = new ProcessBuilder("docker", "compose", "--file", file.toString(), "up", "--detach", "--wait")
                .redirectOutput(Redirect.DISCARD).redirectError(Redirect.DISCARD).start();
        await("the other start").atMost(LIMIT).until(() -> commands("/sleep").size() == 1);

        assertThatThrownBy(() -> new Infrastructure(file, TOO_SHORT)).isInstanceOf(IllegalStateException.class);

        assertThat(other.isAlive()).isTrue();
    }

    /** Its data can be the only trace of an error. */
    @Test
    void should_keep_a_container_that_was_stopped_when_the_drill_began() throws Exception {
        Path file = writeFile(Duration.ZERO);
        docker("compose", "--file", file.toString(), "up", "--detach", "postgres");
        docker("compose", "--file", file.toString(), "stop");
        List<String> stopped = containers();
        assertThat(stopped).hasSize(1);

        new Infrastructure(file, LIMIT).close();

        assertThat(containers()).isEqualTo(stopped);
    }

    /** Until the removal, the containers of a killed drill look like those of somebody else. */
    @Test
    void should_use_no_container_of_a_killed_drill_when_they_are_not_removed_yet(CapturedOutput output)
            throws Exception {
        Path file = writeFile(HANGS);
        killDrillDuringTheStart(file);
        List<String> old = containers();
        writeScript(Duration.ZERO);

        try (Infrastructure next = new Infrastructure(file, LIMIT)) {
            assertThat(containers()).hasSize(2).doesNotContainAnyElementsOf(old);
        }
        assertThat(output).contains("A drill was killed. Waits until its containers are removed, at most 120 seconds");
    }

    @Test
    void should_keep_the_container_of_somebody_else_when_it_has_waited_for_a_removal() throws Exception {
        Path file = writeFile(HANGS);
        docker("compose", "--file", file.toString(), "up", "--detach", "postgres");
        List<String> others = containers();
        assertThat(others).hasSize(1);
        killDrillDuringTheStart(file);
        writeScript(Duration.ZERO);

        new Infrastructure(file, LIMIT).close();

        assertThat(containers()).isEqualTo(others);
    }

    /** The removal of a killed start takes at least 15 seconds. */
    @Test
    void should_not_start_when_the_removal_of_a_killed_drill_takes_too_long() throws Exception {
        Path file = writeFile(HANGS);
        killDrillDuringTheStart(file);

        assertThatThrownBy(() -> new Infrastructure(file, TOO_SHORT)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The containers of a killed drill are not removed after PT5S");
    }

    /** It also has a process that waits to remove its containers. */
    @Test
    void should_not_wait_for_a_drill_that_still_runs() throws Exception {
        Path file = writeFile(Duration.ZERO);
        try (Infrastructure running = new Infrastructure(file, LIMIT)) {
            List<String> started = containers();

            new Infrastructure(file, LIMIT).close();

            assertThat(containers()).hasSize(2).isEqualTo(started);
        }
    }

    /** No start is possible with this file. So the line cannot come after it. */
    @Test
    void should_say_before_the_start_what_it_waits_for_and_how_long(CapturedOutput output) throws Exception {
        Path file = Files.writeString(folder.resolve("compose.yaml"), "services: none");

        assertThatThrownBy(() -> new Infrastructure(file, LIMIT)).isInstanceOf(IllegalStateException.class);

        assertThat(output).contains("PostgreSQL and Kafka of " + file + " are healthy, at most 120 seconds");
    }

    /** The JVM of a drill that has not got further than its first line. */
    static class Starter {

        public static void main(String[] file) throws Exception {
            new Infrastructure(Path.of(file[0]), LIMIT);
        }
    }

    /** At this moment the start is silent. If it wrote a line, it would die by itself, because nobody reads it. */
    private void killDrillDuringTheStart(Path file) throws Exception {
        Files.createDirectory(folder.resolve("temp"));
        Process drill = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Djava.io.tmpdir=" + folder.resolve("temp"), "-cp", System.getProperty("java.class.path"),
                Starter.class.getName(), file.toString())
                .redirectOutput(Redirect.DISCARD).redirectError(Redirect.DISCARD).start();
        await("the first container and the script").atMost(LIMIT)
                .until(() -> containers().size() == 1 && commands("/sleep").size() == 1);
        drill.destroyForcibly().waitFor();
    }

    /** The script can be left over from the killed start. If the start still runs, it goes on now. */
    private void endScriptAndAwaitCommands() {
        commands("/sleep").forEach(ProcessHandle::destroyForcibly);
        await("the end of all commands").atMost(LIMIT).until(() -> commands("").isEmpty());
    }

    private Path writeFile(Duration sleep) throws IOException {
        Files.createSymbolicLink(folder.resolve("sleep"), Path.of("/bin/sleep"));
        return Files.writeString(folder.resolve("compose.yaml"), FILE.formatted(PROJECT, writeScript(sleep)));
    }

    /** Always a new file, because a shell can still read the old one. */
    private Path writeScript(Duration sleep) throws IOException {
        Path script = folder.resolve("slow.sh");
        Files.deleteIfExists(script);
        Files.writeString(script, SCRIPT.formatted(sleep.toSeconds()));
        assertThat(script.toFile().setExecutable(true)).isTrue();
        return script;
    }

    /** The ids, also of containers that do not run. */
    private static List<String> containers() throws Exception {
        return docker("ps", "--all", "--quiet", "--filter", "label=" + LABEL + "project=" + PROJECT);
    }

    /**
     * Every process with a file of this test and with the given text: docker, its child compose, the script, the sleep
     * of the script, and the shell that removes the containers.
     */
    private List<ProcessHandle> commands(String text) {
        return ProcessHandle.allProcesses().filter(process -> {
            String line = Stream.concat(process.info().command().stream(),
                    process.info().arguments().stream().flatMap(Stream::of)).collect(Collectors.joining(" "));
            return line.contains(folder.toString()) && line.contains(text);
        }).toList();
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
