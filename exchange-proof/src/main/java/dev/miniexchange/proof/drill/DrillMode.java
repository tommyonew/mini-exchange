package dev.miniexchange.proof.drill;

import java.util.stream.Stream;

/** How many rounds a drill plays, section 6.3. */
public final class DrillMode {

    private DrillMode() {
    }

    public static boolean isFull() {
        return false;
    }

    public static Stream<Long> seeds(int quick, int full) {
        return Stream.of();
    }
}
