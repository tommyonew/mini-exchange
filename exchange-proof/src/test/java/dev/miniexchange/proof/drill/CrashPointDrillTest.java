package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** When the ten rounds of the full mode die at nearly the same call, they prove little more than one round. */
class CrashPointDrillTest {

    @Test
    void should_die_in_each_of_the_four_books_when_ten_rounds_are_played() {
        assertThat(callsOfTenRounds(Point.K7).stream().sorted()).containsExactly(1, 1, 1, 2, 2, 3, 3, 3, 4, 4);
    }

    /** Each fifth of the range gets two of the ten rounds. So no call is outside of the range. */
    @ParameterizedTest
    @CsvSource({"K1, 600, 80", "K2, 600, 80", "K3, 50, 10", "K4, 15, 5", "K5, 25, 7", "K6, 25, 7"})
    void should_spread_the_calls_when_seeds_are_neighbours(Point point, int firstCall, int callsInAFifth) {
        List<Integer> calls = callsOfTenRounds(point);

        assertThat(calls.stream().map(call -> Math.floorDiv(call - firstCall, callsInAFifth)).sorted())
                .as("the fifth of each call in %s", calls).containsExactly(0, 0, 1, 1, 2, 2, 3, 3, 4, 4);
    }

    /** While the relay waits, many commands come together. With its normal tick, a batch has two or three of them. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_slow_down_the_relay_when_the_service_dies_with_a_batch(Point point) {
        assertThat(CrashPointDrill.settingsOf(point, 20)).containsExactly("--drill.crash.point=" + point,
                "--drill.crash.calls=20", "--exchange.relay.tick=500ms");
    }

    /** K3 counts the runs of the relay, and the others have nothing to do with a batch. */
    @ParameterizedTest
    @EnumSource(names = {"K1", "K2", "K3", "K7"})
    void should_keep_the_relay_as_it_is_when_the_service_dies_without_a_batch(Point point) {
        assertThat(CrashPointDrill.settingsOf(point, 20))
                .containsExactly("--drill.crash.point=" + point, "--drill.crash.calls=20");
    }

    /** The seeds of the drill are the numbers of its rounds. */
    private static List<Integer> callsOfTenRounds(Point point) {
        return LongStream.rangeClosed(1, 10).mapToObj(seed -> CrashPointDrill.callsUntilTheCrash(point, seed)).toList();
    }
}
