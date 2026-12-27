package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Writes into the report what the log of the service tells about its engines and their consumers. */
final class EngineProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final Duration PAUSE = Duration.ofMillis(100);
    private static final Set<Integer> PARTITIONS = Set.of(0, 1, 2, 3);

    private final DrillRound round;
    private final ServiceProcess service;
    private final ServiceLog log;

    /** For P1: the partitions whose engine had an error, because PostgreSQL was away. */
    private Set<Integer> failed;

    EngineProofs(DrillRound round, ServiceProcess service) {
        this.round = round;
        this.service = service;
        this.log = new ServiceLog(service);
    }

    /** For P1, before the kill. An engine that did not exist yet cannot be dropped. */
    void awaitAllEngines() {
        await("the engines of all partitions").atMost(LIMIT)
                .until(() -> log.findPartitionsWithEngine().equals(PARTITIONS));
    }

    /**
     * For P1, while PostgreSQL is away. A consumer that pauses for some seconds can miss the whole failure. Then its
     * engine has no error and is right to stay. So PostgreSQL may only come back when each engine that has a command in
     * Kafka has failed. Commands that wait in the outbox do not count, because no engine knows them.
     */
    void awaitErrors() throws IOException {
        await("an error of each engine with a command in Kafka").atMost(LIMIT).until(() ->
                log.findPartitionsWithOpenError().containsAll(OrderCommandMessages.countUnacknowledged().keySet()));
        failed = log.findPartitionsWithOpenError();
        round.tell("commands in Kafka without an acknowledgment while PostgreSQL was away, by partition: "
                + OrderCommandMessages.countUnacknowledged());
    }

    /**
     * Section 5.5: after an error, the engine of a partition is dropped and built again. The failed batch comes again
     * every second, and it needs a new engine before anything else.
     */
    void proveEnginesWereBuiltAgain() throws IOException, InterruptedException {
        long start = System.nanoTime();
        Set<Integer> again = findBuiltAgain();
        while (!again.equals(failed) && System.nanoTime() - start < LIMIT.toNanos()) {
            service.runFor(PAUSE);
            again = findBuiltAgain();
        }
        round.prove(!failed.isEmpty() && again.equals(failed), "partitions with an error while PostgreSQL was away: "
                + "%s, with a new engine since then: %s, engines in all: %d"
                        .formatted(failed, again, log.countEngines()));
    }

    private Set<Integer> findBuiltAgain() throws IOException {
        Set<Integer> again = new TreeSet<>(failed);
        again.removeAll(log.findPartitionsWithOpenError());
        return again;
    }

    /** Section 5.5: after a standstill, Kafka can shut out the consumers. The health check says DOWN in this time. */
    void tellShutOuts() throws IOException {
        List<OffsetDateTime> away = log.findTimes("Kafka has shut out a consumer");
        List<OffsetDateTime> back = log.findTimes("consumers are back in the consumer group");
        round.tell(away.isEmpty() ? "Kafka has shut out no consumer"
                : "Kafka has shut out a consumer. The health check said DOWN from %s until %s".formatted(away, back));
    }
}
