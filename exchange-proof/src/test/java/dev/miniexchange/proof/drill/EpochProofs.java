package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.ServiceLog.Engine;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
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

    private record Owned(String service, Engine engine) {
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
            List<Owned> owned = findEngines(partition);
            List<Engine> engines = owned.stream().map(Owned::engine).toList();
            long late = countLate(commands, engines);
            long unknown = commands.stream().filter(command -> command.epoch() == UNKNOWN).count();
            long shared = countShared(engines);
            round.prove(late == 0 && unknown == 0 && shared == 0, ("partition %d: %s. %d commands were settled after a "
                    + "newer epoch had begun, %d are in no log, and %d claims gave an epoch that was there already")
                    .formatted(partition, describe(owned, commands, paused), late, unknown, shared));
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
        return ServiceLog.findEpochs(new ServiceLog(first), new ServiceLog(second));
    }

    private List<Settled> findCommands(int partition, Map<String, Long> epochs) {
        return jdbc.query("SELECT event_id, processed_at FROM processed_event WHERE partition_id = ?",
                (command, row) -> new Settled(epochs.getOrDefault(command.getString("event_id"), UNKNOWN),
                        command.getTimestamp("processed_at").toInstant()), partition);
    }

    /** The oldest first. */
    private List<Owned> findEngines(int partition) throws IOException {
        List<Owned> engines = new ArrayList<>();
        new ServiceLog(first).findEngines().forEach(engine -> engines.add(new Owned("first", engine)));
        new ServiceLog(second).findEngines().forEach(engine -> engines.add(new Owned("second", engine)));
        return engines.stream().filter(owned -> owned.engine().partition() == partition)
                .sorted(Comparator.comparing(owned -> owned.engine().epoch())).toList();
    }

    /**
     * The numbers of commands can be wrong by the batch at the pause, because the first service writes its line about
     * this batch only after the wake-up. The second one can have named the same commands before that.
     */
    private static String describe(List<Owned> engines, List<Settled> commands, Instant paused) {
        return engines.stream().map(owned -> "epoch %d is of the %s service since %+dms, settled %d commands".formatted(
                owned.engine().epoch(), owned.service(), Duration.between(paused, owned.engine().time()).toMillis(),
                commands.stream().filter(command -> command.epoch() == owned.engine().epoch()).count()))
                .collect(Collectors.joining("; "));
    }

    /** Each claim gives a new epoch. So this many claims have given one that an engine had already. */
    static long countShared(List<Engine> engines) {
        return engines.size() - engines.stream().map(Engine::epoch).distinct().count();
    }

    /**
     * Those that an engine settled although a newer one had the partition already. A claim waits for the batch that
     * has the partition, and the line about the new engine comes after the claim, usually 10 to 30 ms later. A late
     * command in this short time is not counted. The line has no microseconds.
     */
    static long countLate(List<Settled> commands, List<Engine> engines) {
        return commands.stream().filter(command -> engines.stream().anyMatch(engine -> engine.epoch() > command.epoch()
                && command.time().isAfter(engine.time().toInstant().plusMillis(1)))).count();
    }
}
