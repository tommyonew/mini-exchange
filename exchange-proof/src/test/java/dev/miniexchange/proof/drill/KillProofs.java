package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Writes the proof lines of a kill at a random moment into the report, section 6.3. A kill at a moment without work
 * proves nothing. So the lines show the work that it has cut off.
 */
final class KillProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    /** In milliseconds. Step 3 of a round: the clients send for about three seconds before the failure. */
    private static final int TRAFFIC = 3_000;

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final int moment;

    /** All requests before this one had their reply before the kill. */
    private int firstOpenRequest;
    private Instant killed;

    /** The seed chooses the moment, anywhere in the time of the traffic. */
    KillProofs(DrillRound round, JdbcTemplate jdbc, long seed) {
        this.round = round;
        this.jdbc = jdbc;
        Random random = new Random(seed);
        // The first number is nearly the same for every eighth seed.
        random.nextInt(TRAFFIC);
        moment = random.nextInt(TRAFFIC);
    }

    /** Step 4. The kill returns how its victim has ended. The traffic begins with the first confirmed order. */
    void kill(ServiceProcess service, Callable<String> kill) throws Exception {
        await("the first confirmed order").atMost(LIMIT).until(() -> !findRequests(Stored.class::isInstance).isEmpty());
        service.runFor(Duration.ofMillis(moment));
        List<Exchange> before = round.journal().exchanges();
        firstOpenRequest = (int) before.stream().takeWhile(exchange -> exchange.reply().isPresent()).count();
        String end = kill.call();
        killed = Instant.now();
        assertThat(end).as("the end after the kill").contains("exit code 137");
    }

    /** This needs a service that is ready, because the clients send these requests again until they get an answer. */
    void proveWorkWasCutOff() {
        Set<Request> cutOff = findRequests(KillProofs::isCutOff);
        await("an answer to each of " + cutOff).atMost(LIMIT)
                .until(() -> findRequests(reply -> !(reply instanceof Unknown)).containsAll(cutOff));
        long waiting = jdbc.queryForObject("""
                SELECT count(*) FROM orders WHERE accepted_at < ? AND (processed_at IS NULL OR processed_at > ?)
                """, Long.class, Timestamp.from(killed), Timestamp.from(killed));
        round.prove(!cutOff.isEmpty() || waiting > 0, ("killed %d ms after the first order: %d requests got no reply "
                + "and were answered later, and %d orders waited for the engine")
                .formatted(moment, cutOff.size(), waiting));
    }

    /** No reply, or a 500. A request without a connection was not sent, so it was not under way. */
    private static boolean isCutOff(Reply reply) {
        return reply instanceof Unknown unknown && !unknown.reason().contains("ConnectException");
    }

    /** The different requests with such a reply. Those that had their reply before the kill are left out. */
    private Set<Request> findRequests(Predicate<Reply> which) {
        return round.journal().exchanges().stream().skip(firstOpenRequest)
                .filter(exchange -> exchange.reply().filter(which).isPresent())
                .map(Exchange::request).collect(Collectors.toSet());
    }
}
