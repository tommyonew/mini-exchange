package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;

/** What the log of a service tells a drill. The service and the drill have the same clock. */
@RequiredArgsConstructor
final class ServiceLog {

    private static final String NEW_ENGINE = " has a new engine in epoch ";
    private static final Pattern PARTITION = Pattern.compile("Partition (\\d+)" + NEW_ENGINE);

    private final ServiceProcess service;

    int countEngines() throws IOException {
        return service.findLines(NEW_ENGINE).size();
    }

    Set<Integer> findPartitionsWithNewEngine(Instant since) throws IOException {
        return service.findLines(NEW_ENGINE).stream().filter(line -> timeOf(line).toInstant().isAfter(since))
                .map(PARTITION::matcher).filter(Matcher::find).map(number -> Integer.valueOf(number.group(1)))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    List<OffsetDateTime> findTimes(String text) throws IOException {
        return service.findLines(text).stream().map(ServiceLog::timeOf).toList();
    }

    private static OffsetDateTime timeOf(String line) {
        return OffsetDateTime.parse(line.substring(0, line.indexOf(' ')));
    }
}
