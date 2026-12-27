package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;

/** Writes into the report what the log of the service tells about its engines and their consumers. */
final class EngineProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final Set<Integer> PARTITIONS = Set.of(0, 1, 2, 3);

    private final DrillRound round;
    private final ServiceLog log;

    EngineProofs(DrillRound round, ServiceProcess service) {
        this.round = round;
        this.log = new ServiceLog(service);
    }

    /** For P1, before the kill. An engine that did not exist yet cannot be dropped. */
    void awaitAllEngines() {
        await("the engines of all partitions").atMost(LIMIT)
                .until(() -> log.findPartitionsWithNewEngine(Instant.EPOCH).equals(PARTITIONS));
    }

    /** Section 5.5: after a standstill, Kafka can shut out the consumers. The health check says DOWN in this time. */
    void tellShutOuts() throws IOException {
        List<OffsetDateTime> away = log.findTimes("Kafka has shut out a consumer");
        List<OffsetDateTime> back = log.findTimes("consumers are back in the consumer group");
        round.tell(away.isEmpty() ? "Kafka has shut out no consumer"
                : "Kafka has shut out a consumer. The health check said DOWN from %s until %s".formatted(away, back));
    }
}
