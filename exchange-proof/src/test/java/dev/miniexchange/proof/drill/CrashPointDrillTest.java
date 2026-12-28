package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.util.Collections;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** When the ten rounds of the full mode die at nearly the same call, they prove little more than one round. */
class CrashPointDrillTest {

    @Test
    void should_die_in_each_of_the_four_books_when_ten_rounds_are_played() {
        List<Integer> calls = callsOfTenRounds(Point.K7);

        assertThat(List.of(1, 2, 3, 4)).allSatisfy(book ->
                assertThat(Collections.frequency(calls, book)).as("rounds of book %d in %s", book, calls)
                        .isBetween(2, 3));
    }

    /** Each fifth of the range gets two of the ten rounds. So no call is outside of the range. */
    @ParameterizedTest
    @CsvSource({"K1, 600, 80", "K2, 600, 80", "K3, 50, 10", "K4, 75, 15", "K5, 250, 50", "K6, 250, 50"})
    void should_spread_the_calls_when_seeds_are_neighbours(Point point, int firstCall, int callsInAFifth) {
        List<Integer> calls = callsOfTenRounds(point);

        assertThat(calls.stream().map(call -> Math.floorDiv(call - firstCall, callsInAFifth)).sorted())
                .as("the fifth of each call in %s", calls).containsExactly(0, 0, 1, 1, 2, 2, 3, 3, 4, 4);
    }

    /** The seeds of the drill are the numbers of its rounds. */
    private static List<Integer> callsOfTenRounds(Point point) {
        return LongStream.rangeClosed(1, 10).mapToObj(seed -> CrashPointDrill.callsUntilTheCrash(point, seed)).toList();
    }
}
