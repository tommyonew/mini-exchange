package dev.miniexchange.proof.drill;

import java.time.Duration;
import java.util.concurrent.Callable;

/**
 * A number that the service only shows after a commit, in a counter or in its log. A drill sees the commit in the
 * database, and the number can come a moment later.
 */
final class LateNumber {

    private LateNumber() {
    }

    static <T extends Number> T await(long enough, Duration limit, Callable<T> number) throws Exception {
        return number.call();
    }
}
