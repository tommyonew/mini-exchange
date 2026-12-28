package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Drill P4 of section 6.3: the service stands still, a second one takes over, and the first one wakes up late. */
@Timeout(300)
@EnabledIf(value = "dev.miniexchange.proof.drill.DrillMode#isFull",
        disabledReason = "Only the full mode plays P4: -Ddrill.mode=full")
class PausedEngineDrill extends DrillSetup {

    static Stream<Long> seeds() {
        return DrillMode.seeds(0, 10);
    }

    @ParameterizedTest(name = "P4, seed {0}")
    @MethodSource("seeds")
    void should_refuse_old_engine_when_it_wakes_up(long seed) throws Exception {
        DrillRound played = play("P4", seed, round -> {
            ServiceProcess first = round.startService();
            round.deposit(MUCH_MORE);
            round.startTraffic();
            PauseProofs proofs = new PauseProofs(round, jdbc, first);
            proofs.pauseInTheMiddleOfABatch(seed);
            ServiceProcess second = round.startSecondService();
            proofs.sendToTheSecondService(second, Duration.ofSeconds(20));
            proofs.wakeUpTheFirstService();
            proofs.sendAfterTheWakeUp(Duration.ofSeconds(5));
            round.proveAfterDraining(proofs::proveOpenBatchesWereRefused);
            round.proveAfterDraining(() -> new EpochProofs(round, jdbc, first, second)
                    .proveEpochsNeverGoBack(proofs.paused()));
        });

        assertThat(played.problems()).isEmpty();
        assertThat(played.folder().resolve("report.txt")).content().startsWith("GREEN")
                .containsPattern("in the middle of a batch at the pause. It was refused \\d+ ms after the wake-up, ")
                .contains("ok   at the wake-up, the second service had the newest epoch of each partition: ")
                .satisfies(PausedEngineDrill::tellsTheEpochsOfEachPartition);
    }

    /** The numbers are free. An error of the first engine or a pause in its first claim changes them. */
    private static void tellsTheEpochsOfEachPartition(String report) {
        assertThat(IntStream.range(0, 4)).allSatisfy(partition -> assertThat(report).containsPattern(
                "ok   partition " + partition + ": .*epoch \\d+ is of the second service since \\S+, settled \\d+ "
                        + "commands.* 0 commands were settled after a newer epoch had begun, 0 are in no log"));
    }
}
