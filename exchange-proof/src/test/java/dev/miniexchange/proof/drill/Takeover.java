package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

/**
 * For P4, by partition: the newest epoch in the database, the newest one that the second service had, the consumer in
 * Kafka, and the commands that wait there. All of it comes from one look while the first service stands still.
 */
record Takeover(Map<Integer, Long> newestEpochs, Map<Integer, Long> epochs, Map<Integer, String> owners,
        Map<Integer, Long> work) {

    private static final String SECOND = "exchange-2-";

    static Takeover look(JdbcTemplate jdbc, ServiceLog second) throws IOException {
        Map<Integer, Long> newest = new TreeMap<>();
        jdbc.query("SELECT partition_id, epoch FROM engine_partition",
                (RowCallbackHandler) row -> newest.put(row.getInt("partition_id"), row.getLong("epoch")));
        Map<Integer, Long> epochs = new TreeMap<>();
        second.findEngines().forEach(engine -> epochs.merge(engine.partition(), engine.epoch(), Math::max));
        return new Takeover(newest, epochs, OrderCommandMessages.findOwners(),
                OrderCommandMessages.countUnacknowledged());
    }

    boolean isComplete() {
        return hasNewestEpochs() && hasPartitions() && hasWork();
    }

    /** From then on, only the second service itself can take a newer one, until the first one wakes up. */
    boolean hasNewestEpochs() {
        return epochs.equals(newestEpochs);
    }

    boolean hasPartitions() {
        return owners.keySet().equals(newestEpochs.keySet())
                && owners.values().stream().allMatch(owner -> owner.startsWith(SECOND));
    }

    boolean hasWork() {
        return !work.isEmpty();
    }

    void prove(DrillRound round) {
        round.prove(hasNewestEpochs(), "at the wake-up, the second service had the newest epoch of each partition: "
                + "%s, in the database: %s".formatted(epochs, newestEpochs));
        round.prove(hasPartitions() && hasWork(), "at the wake-up, the partitions belonged to %s, and the commands "
                .formatted(owners) + "without an acknowledgment were " + work);
    }
}
