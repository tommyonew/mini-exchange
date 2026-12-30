package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ProcessArgumentsTest {

    private static final String WAIT = "read wait; exit";

    /** The class path of the service alone is longer than one page of memory, which has 4,096 characters. */
    @Test
    void should_find_every_argument_when_the_line_is_longer_than_a_page() throws Exception {
        String longOne = "x".repeat(10_000);
        Process process = new ProcessBuilder("sh", "-c", WAIT, longOne, "last").start();
        try {
            // For some milliseconds after its start, macOS can show a process without its arguments.
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(ProcessArguments.of(process.toHandle())).containsExactly("-c", WAIT, longOne, "last"));
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    void should_find_nothing_when_the_process_has_ended() throws Exception {
        Process process = new ProcessBuilder("sh", "-c", "exit").start();
        assertThat(process.waitFor(10, TimeUnit.SECONDS)).isTrue();

        assertThat(ProcessArguments.of(process.toHandle())).isEmpty();
    }
}
