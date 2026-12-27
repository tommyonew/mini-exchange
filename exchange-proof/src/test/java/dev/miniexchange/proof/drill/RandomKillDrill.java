package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Drill R of section 6.3: a kill -9 of the service at a random moment of the traffic. */
@Timeout(300)
class RandomKillDrill extends DrillSetup {

    static Stream<Long> seeds() {
        return DrillMode.seeds(10, 100);
    }

    @ParameterizedTest(name = "R, seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_service_is_killed_at_random(long seed) throws Exception {
        DrillRound played = play("R", seed, round -> {
            KillProofs proofs = new KillProofs(round, jdbc, seed);
            ServiceProcess service = round.startService();
            round.startTraffic();
            proofs.kill(service, () -> {
                service.kill();
                return service.toString();
            });
            proofs.proveKafkaHasEveryCommandWithoutEffect();
            round.startService();
            round.continueTraffic();
            round.awaitEnoughTraffic();
            proofs.proveWorkWasCutOff();
        });

        assertThat(played.problems()).isEmpty();
        assertThat(played.folder().resolve("report.txt")).content().startsWith("GREEN").contains("exit code 137");
    }
}
