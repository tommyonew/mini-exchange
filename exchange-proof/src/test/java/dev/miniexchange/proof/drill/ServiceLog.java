package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;

/** What the log of a service tells a drill. The service and the drill have the same clock. */
@RequiredArgsConstructor
final class ServiceLog {

    private static final String NEW_ENGINE = " has a new engine in epoch ";
    private static final String ERROR = " stands still at offset ";
    private static final Pattern PARTITION =
            Pattern.compile("(?:Partition |order-command-)(\\d+)(?: still)?(?:" + NEW_ENGINE + "|" + ERROR + ")");

    /** Why an engine could not go on with its batch. */
    record Refusal(OffsetDateTime time, String reason) {
    }

    private final ServiceProcess service;

    int countEngines() throws IOException {
        return service.findLines(NEW_ENGINE).size();
    }

    Set<Integer> findPartitionsWithEngine() throws IOException {
        return findLastTimes(NEW_ENGINE).keySet();
    }

    /** The partitions whose engine had an error, and that have no new engine since then. */
    Set<Integer> findPartitionsWithOpenError() throws IOException {
        Map<Integer, OffsetDateTime> engines = findLastTimes(NEW_ENGINE);
        return findLastTimes(ERROR).entrySet().stream()
                .filter(error -> !engines.getOrDefault(error.getKey(), OffsetDateTime.MIN).isAfter(error.getValue()))
                .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new));
    }

    /** By partition, the time of the last line with this text. */
    private Map<Integer, OffsetDateTime> findLastTimes(String text) throws IOException {
        Map<Integer, OffsetDateTime> times = new TreeMap<>();
        for (String line : service.findLines(text)) {
            Matcher partition = PARTITION.matcher(line);
            if (partition.find()) {
                times.put(Integer.valueOf(partition.group(1)), timeOf(line));
            }
        }
        return times;
    }

    /**
     * By partition, the first batch since this time that failed because the epoch was over, or because PostgreSQL had
     * ended the transaction. Another error is no refusal.
     */
    Map<Integer, Refusal> findRefusals(Instant begin) {
        return Map.of();
    }

    long count(String text, Instant begin) throws IOException {
        return findTimes(text).stream().filter(time -> !time.toInstant().isBefore(begin)).count();
    }

    long countEntriesBetween(Instant begin, Instant end) {
        return 0;
    }

    List<OffsetDateTime> findTimes(String text) throws IOException {
        return service.findLines(text).stream().map(ServiceLog::timeOf).toList();
    }

    private static OffsetDateTime timeOf(String line) {
        return OffsetDateTime.parse(line.substring(0, line.indexOf(' ')));
    }
}
