package dev.miniexchange.proof.drill;

import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * How many rounds a drill plays, section 6.3. The quick mode is the default, and -Ddrill.mode=full plays all rounds.
 * With -Ddrill.rounds=3, each drill of the mode plays three rounds.
 */
public final class DrillMode {

    private DrillMode() {
    }

    /** Also the condition of the drills that only the full mode has. */
    public static boolean isFull() {
        String mode = System.getProperty("drill.mode", "quick");
        return switch (mode) {
            case "quick" -> false;
            case "full" -> true;
            default -> throw new IllegalArgumentException("drill.mode is quick or full, but not " + mode);
        };
    }

    /** The seeds are the numbers of the rounds. */
    public static Stream<Long> seeds(int quick, int full) {
        String usual = String.valueOf(isFull() ? full : quick);
        return LongStream.rangeClosed(1, Long.parseLong(System.getProperty("drill.rounds", usual))).boxed();
    }
}
