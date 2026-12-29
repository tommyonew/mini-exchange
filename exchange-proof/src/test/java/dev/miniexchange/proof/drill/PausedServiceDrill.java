package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A paused service holds its port and its transactions, and nobody sees it. So no round may leave one behind. */
@Timeout(300)
class PausedServiceDrill extends DrillSetup {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    PausedServiceDrill() {
        super(DrillRoundDrill.REPORTS);
    }

    /**
     * It is the second service of its round. The first one is already gone, so only port 8081 is taken. The advice must
     * not end the service of a drill that still runs, for example in another folder.
     */
    @Test
    void should_say_how_to_end_it_when_a_paused_service_is_left() throws Exception {
        play("left", 17, round -> {
            ServiceProcess left = round.startSecondService();
            left.awaitReady();
            left.pause();

            assertThatThrownBy(() -> play("next", 18, none -> { })).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("port 8081").hasMessageContaining("If another drill still runs, wait for its "
                            + "end. If not, a drill has left this one: kill -9 " + left.pid());

            ProcessHandle.of(left.pid()).orElseThrow().destroy();
            assertThat(left.diesWithin(Duration.ofSeconds(3))).as("ended by a normal kill in the pause").isFalse();
            left.wakeUp();
            assertThat(left.diesWithin(LIMIT)).as("ended by a normal kill after the pause").isTrue();
            assertThat(left.toString()).startsWith("exit code 143,");
        });
    }

    /** The error comes while the first service is paused and the second one starts. */
    @Test
    void should_leave_no_service_behind_when_the_round_ends_early() {
        List<ProcessHandle> services = new ArrayList<>();
        assertThatThrownBy(() -> play("ended", 19, round -> {
            ServiceProcess first = round.startService();
            services.add(ProcessHandle.of(first.pid()).orElseThrow());
            first.awaitReady();
            first.pause();
            services.add(ProcessHandle.of(round.startSecondService().pid()).orElseThrow());
            throw new IllegalStateException("planted");
        })).hasMessage("planted");

        assertThat(services).hasSize(2).noneMatch(ProcessHandle::isAlive);
    }
}
