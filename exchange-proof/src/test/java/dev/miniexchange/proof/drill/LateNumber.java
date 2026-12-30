package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.time.Duration;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;

/**
 * A number that the service only shows after a commit, in a counter or in its log. A drill sees the commit in the
 * database, and the number can come a moment later.
 */
final class LateNumber {

    /** Asks the service, or reads its log. */
    interface Source<T extends Number> {

        T read() throws IOException;
    }

    private LateNumber() {
    }

    /** After the limit, it gives the last number. Then the claim about it is red and shows it. */
    static <T extends Number> T await(long enough, Duration limit, Source<T> number) throws IOException {
        try {
            return Awaitility.await().atMost(limit).until(number::read, now -> now.doubleValue() >= enough);
        } catch (ConditionTimeoutException e) {
            return number.read();
        }
    }
}
