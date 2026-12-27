package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;

/** For P4: which service had which partition, and when. Section 4.8: the epoch check refuses an old engine. */
@RequiredArgsConstructor
final class EpochProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final Duration PAUSE = Duration.ofMillis(100);

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final ServiceProcess first;
    private final ServiceProcess second;

    /**
     * For the end of step 6, because each command must be settled then. The database has the order of the commands, and
     * the logs have their epochs. A command after one with a newer epoch comes from an engine that was not refused.
     */
    void proveEpochsNeverGoBack(Instant paused) throws IOException, InterruptedException {
        Map<String, Long> epochs = awaitEpochOfEachCommand();
        round.tell("the engines of each partition, with their times from the pause on:");
        for (int partition : jdbc.queryForList("SELECT partition_id FROM engine_partition ORDER BY 1", Integer.class)) {
            List<Long> inOrder = findCommands(partition).stream().map(command -> epochs.getOrDefault(command, 0L))
                    .toList();
            round.prove(countLate(inOrder) == 0 && !inOrder.contains(0L),
                    "partition %d: %s".formatted(partition, describe(partition, inOrder, paused)));
        }
    }

    /** A service writes the line about a batch just after the commit. */
    private Map<String, Long> awaitEpochOfEachCommand() throws IOException, InterruptedException {
        List<String> commands = jdbc.queryForList("SELECT event_id FROM processed_event", String.class);
        long start = System.nanoTime();
        Map<String, Long> epochs = findEpochs();
        while (!epochs.keySet().containsAll(commands) && System.nanoTime() - start < LIMIT.toNanos()) {
            first.runFor(PAUSE);
            epochs = findEpochs();
        }
        return epochs;
    }

    private Map<String, Long> findEpochs() throws IOException {
        Map<String, Long> epochs = new HashMap<>(new ServiceLog(first).findEpochs());
        epochs.putAll(new ServiceLog(second).findEpochs());
        return epochs;
    }

    private List<String> findCommands(int partition) {
        return jdbc.queryForList("SELECT event_id FROM processed_event WHERE partition_id = ? ORDER BY seq",
                String.class, partition);
    }

    private String describe(int partition, List<Long> inOrder, Instant paused) throws IOException {
        Map<Long, String> engines = new TreeMap<>();
        for (Map.Entry<String, ServiceProcess> service : Map.of("first", first, "second", second).entrySet()) {
            new ServiceLog(service.getValue()).findEngines().stream().filter(engine -> engine.partition() == partition)
                    .forEach(engine -> engines.put(engine.epoch(), "epoch %d is of the %s service since %+dms, "
                            .formatted(engine.epoch(), service.getKey(),
                                    Duration.between(paused, engine.time()).toMillis())
                            + "settled %d commands".formatted(Collections.frequency(inOrder, engine.epoch()))));
        }
        return String.join("; ", engines.values()) + ". %d commands came after a newer epoch, %d are in no log"
                .formatted(countLate(inOrder), Collections.frequency(inOrder, 0L));
    }

    private static long countLate(List<Long> inOrder) {
        long newest = 0;
        long late = 0;
        for (long epoch : inOrder) {
            newest = Math.max(newest, epoch);
            late += epoch < newest ? 1 : 0;
        }
        return late;
    }
}
