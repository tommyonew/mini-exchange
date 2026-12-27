package dev.miniexchange.proof.drill;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** How many rounds of each drill were red. The rounds go on after a red one, so its seed must not get lost. */
public final class DrillSummary {

    private record Round(long seed, boolean green) {
    }

    private final Map<String, List<Round>> drills = new LinkedHashMap<>();

    public void add(String drill, long seed, boolean green) {
        drills.computeIfAbsent(drill, name -> new ArrayList<>()).add(new Round(seed, green));
    }

    /** One line for each drill. */
    public List<String> lines() {
        return drills.entrySet().stream().map(drill -> toLine(drill.getKey(), drill.getValue())).toList();
    }

    private static String toLine(String drill, List<Round> rounds) {
        List<Long> red = rounds.stream().filter(round -> !round.green()).map(Round::seed).toList();
        return "%s: rounds %d, red %d, seeds of the red rounds %s".formatted(drill, rounds.size(), red.size(), red);
    }

    /** The file stands next to the folders of the rounds. */
    public void write(Path reports) throws IOException {
        Files.createDirectories(reports);
        Files.write(reports.resolve(DrillReport.timeNow() + "-summary.txt"), lines());
    }
}
