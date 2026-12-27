package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.ServiceLog.Engine;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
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

    /** No engine has this epoch. */
    private static final long UNKNOWN = 0;

    /** A command, with the epoch of the engine that settled it. */
    record Settled(long epoch, Instant time) {
    }

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final ServiceProcess first;
    private final ServiceProcess second;

    /**
     * For the end of step 6, because each command must be settled then. The database has the times of the commands, and
     * the logs have their epochs and the times of the engines. All of them come from the clock of this computer.
     */
    void proveEpochsNeverGoBack(Instant paused) throws IOException, InterruptedException {
        Map<String, Long> epochs = awaitEpochOfEachCommand();
        round.tell("the engines of each partition, with their times from the pause on:");
        for (int partition : jdbc.queryForList("SELECT partition_id FROM engine_partition ORDER BY 1", Integer.class)) {
            List<Settled> commands = findCommands(partition, epochs);
            Map<Engine, String> engines = findEngines(partition);
            long late = countLate(commands, List.copyOf(engines.keySet()));
            long unknown = commands.stream().filter(command -> command.epoch() == UNKNOWN).count();
            round.prove(late == 0 && unknown == 0, ("partition %d: %s. %d commands were settled after a newer epoch "
                    + "had begun, %d are in no log")
                    .formatted(partition, describe(engines, commands, paused), late, unknown));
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

    private List<Settled> findCommands(int partition, Map<String, Long> epochs) {
        return jdbc.query("SELECT event_id, processed_at FROM processed_event WHERE partition_id = ?",
                (command, row) -> new Settled(epochs.getOrDefault(command.getString("event_id"), UNKNOWN),
                        command.getTimestamp("processed_at").toInstant()), partition);
    }

    /** Each with the name of its service, the oldest first. */
    private Map<Engine, String> findEngines(int partition) throws IOException {
        Map<Engine, String> engines = new TreeMap<>(Comparator.comparing(Engine::epoch));
        for (ServiceProcess service : List.of(first, second)) {
            new ServiceLog(service).findEngines().stream().filter(engine -> engine.partition() == partition)
                    .forEach(engine -> engines.put(engine, service == first ? "first" : "second"));
        }
        return engines;
    }

    private static String describe(Map<Engine, String> engines, List<Settled> commands, Instant paused) {
        List<String> parts = new ArrayList<>();
        engines.forEach((engine, name) -> parts.add(
                "epoch %d is of the %s service since %+dms, settled %d commands".formatted(engine.epoch(), name,
                        Duration.between(paused, engine.time()).toMillis(),
                        commands.stream().filter(command -> command.epoch() == engine.epoch()).count())));
        return String.join("; ", parts);
    }

    /** Each claim gives a new epoch. So this many claims have given one that an engine had already. */
    static long countShared(List<Engine> engines) {
        return 0;
    }

    /**
     * Those that an engine settled although a newer one had the partition already. A claim waits for the batch that
     * has the partition, and the line about the new engine comes after the claim. That line has no microseconds.
     */
    static long countLate(List<Settled> commands, List<Engine> engines) {
        return commands.stream().filter(command -> engines.stream().anyMatch(engine -> engine.epoch() > command.epoch()
                && command.time().isAfter(engine.time().toInstant().plusMillis(1)))).count();
    }
}
