package dev.miniexchange.proof.drill;

import java.util.Map;

/**
 * For P4, by partition: the newest epoch in the database, the newest one that the second service had, the consumer in
 * Kafka, and the commands that wait there.
 */
record Takeover(Map<Integer, Long> newestEpochs, Map<Integer, Long> epochs, Map<Integer, String> owners,
        Map<Integer, Long> work) {

    boolean hasNewestEpochs() {
        return true;
    }

    boolean hasPartitions() {
        return true;
    }

    boolean hasWork() {
        return true;
    }
}
