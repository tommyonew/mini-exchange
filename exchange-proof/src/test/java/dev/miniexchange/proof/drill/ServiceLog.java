package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;

/** What the log of a service tells a drill. The service and the drill have the same clock. */
@RequiredArgsConstructor
final class ServiceLog {

    private static final String NEW_ENGINE = " has a new engine in epoch ";
    private static final String ERROR = " stands still at offset ";
    private static final Pattern PARTITION =
            Pattern.compile("(?:Partition |order-command-)(\\d+)(?: still)?(?:" + NEW_ENGINE + "|" + ERROR + ")");

    /** The first line of an entry. The lines after it, for example a stack trace, belong to the same entry. */
    private static final Pattern FIRST_LINE =
            Pattern.compile("(\\d{4}-\\d\\d-\\d\\dT\\S+) +\\w+ \\d+ --- \\[(.+?)] .*");
    private static final Pattern FENCED =
            Pattern.compile("PartitionFencedException: Epoch (\\d+ of partition \\d+) is over");
    private static final Pattern ENGINE = Pattern.compile("Partition (\\d+)" + NEW_ENGINE + "(\\d+): ");
    private static final Pattern SETTLED = Pattern.compile(" settled a batch in epoch (\\d+): \\[(.+?)], ");
    private static final Pattern ORDER = Pattern.compile(": Order (\\d+) of .+ is accepted: ");
    private static final String TIMEOUT = "terminating connection due to idle-in-transaction timeout";

    private record Entry(OffsetDateTime time, String thread, String text) {
    }

    /** Why an engine could not go on with its batch. */
    record Refusal(OffsetDateTime time, String reason) {
    }

    /** An engine takes a partition with a new epoch. */
    record Engine(int partition, long epoch, OffsetDateTime time) {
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
     * ended the transaction. Another error is no refusal. When the rollback fails too, the entry of the batch has only
     * that error, and the reason is in an earlier entry of the same thread.
     */
    Map<Integer, Refusal> findRefusals(Instant begin) throws IOException {
        Map<Integer, Refusal> refusals = new TreeMap<>();
        Map<String, String> batches = new HashMap<>();
        for (Entry entry : findEntriesSince(begin)) {
            String batch = batches.merge(entry.thread(), entry.text(), String::concat);
            Matcher partition = PARTITION.matcher(entry.text());
            if (entry.text().contains(ERROR) && partition.find()) {
                batches.remove(entry.thread());
                findReason(batch).ifPresent(reason -> refusals.putIfAbsent(Integer.valueOf(partition.group(1)),
                        new Refusal(entry.time(), reason)));
            }
        }
        return refusals;
    }

    private static Optional<String> findReason(String batch) {
        Matcher fenced = FENCED.matcher(batch);
        if (fenced.find()) {
            return Optional.of("epoch " + fenced.group(1) + " was over");
        }
        return batch.contains(TIMEOUT) ? Optional.of("PostgreSQL had ended its transaction") : Optional.empty();
    }

    private List<Entry> findEntriesSince(Instant begin) throws IOException {
        List<Entry> entries = new ArrayList<>();
        for (String line : service.findLines("")) {
            Matcher first = FIRST_LINE.matcher(line);
            if (first.matches()) {
                entries.add(new Entry(OffsetDateTime.parse(first.group(1)), first.group(2), line));
            } else if (!entries.isEmpty()) {
                Entry last = entries.remove(entries.size() - 1);
                entries.add(new Entry(last.time(), last.thread(), last.text() + System.lineSeparator() + line));
            }
        }
        return entries.stream().filter(entry -> !isBefore(entry.time(), begin)).toList();
    }

    List<Engine> findEngines() throws IOException {
        return service.findLines(NEW_ENGINE).stream()
                .flatMap(line -> ENGINE.matcher(line).results().map(engine -> new Engine(
                        Integer.parseInt(engine.group(1)), Long.parseLong(engine.group(2)), timeOf(line)))).toList();
    }

    /**
     * By command, the epoch of the engine that settled it. The line about a batch names all its commands, also those
     * that an older batch had settled. So the first line that names a command counts, in whichever log it is. A cancel
     * that came too early would be named before it is settled, but P4 has none, because the relays keep the order.
     */
    static Map<String, Long> findEpochs(ServiceLog... logs) throws IOException {
        List<String> batches = new ArrayList<>();
        for (ServiceLog log : logs) {
            batches.addAll(log.service.findLines(" settled a batch "));
        }
        batches.sort(Comparator.comparing(ServiceLog::timeOf));
        Map<String, Long> epochs = new HashMap<>();
        for (String line : batches) {
            SETTLED.matcher(line).results().forEach(batch -> Stream.of(batch.group(2).split(", "))
                    .forEach(command -> epochs.putIfAbsent(command, Long.valueOf(batch.group(1)))));
        }
        return epochs;
    }

    /** The orders that the service wanted to store since this time. The commit comes after the line in the log. */
    List<Long> findOrders(Instant begin) throws IOException {
        return service.findLines(" is accepted: ").stream().filter(line -> !isBefore(timeOf(line), begin))
                .flatMap(line -> ORDER.matcher(line).results().map(order -> Long.valueOf(order.group(1)))).toList();
    }

    long count(String text, Instant begin) throws IOException {
        return findTimes(text).stream().filter(time -> !isBefore(time, begin)).count();
    }

    /** Without the milliseconds of the begin and of the end, because nobody knows on which side their entries are. */
    long countEntriesBetween(Instant begin, Instant end) throws IOException {
        return findEntriesSince(begin.plusMillis(1)).stream().filter(entry -> isBefore(entry.time(), end)).count();
    }

    List<OffsetDateTime> findTimes(String text) throws IOException {
        return service.findLines(text).stream().map(ServiceLog::timeOf).toList();
    }

    /** The log cuts its times to milliseconds. So an entry of the same millisecond can look too old. */
    private static boolean isBefore(OffsetDateTime time, Instant moment) {
        return time.toInstant().isBefore(moment.truncatedTo(ChronoUnit.MILLIS));
    }

    private static OffsetDateTime timeOf(String line) {
        return OffsetDateTime.parse(line.substring(0, line.indexOf(' ')));
    }
}
