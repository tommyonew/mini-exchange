package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** The report of one round, in a folder of its own. It is red from the beginning until all checks have run. */
final class DrillReport {

    private static final String FILE = "report.txt";

    /** Writes one or more lines of the report. */
    public interface Proof {

        void write() throws IOException, InterruptedException;
    }

    private final List<String> lines = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private final Queue<Proof> late = new ArrayDeque<>();
    private final String name;
    private final Path folder;
    private boolean checked;
    private String end = "not finished";

    DrillReport(Path reports, String drill, long seed) throws IOException {
        name = drill + ", seed " + seed;
        folder = reports.resolve(timeNow() + "-" + drill + "-seed" + seed);
        Files.createDirectories(folder);
        write();
    }

    /** The names of the reports begin with it. */
    static String timeNow() {
        return LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
    }

    /** A claim that does not hold makes the round red. */
    void prove(boolean holds, String claim) {
        lines.add((holds ? "ok   " : "RED  ") + claim);
        if (!holds) {
            problems.add(claim);
        }
    }

    /** For a proof that needs a drained system. Until it is written, the round cannot be green. */
    void proveAfterDraining(Proof proof) {
        late.add(proof);
    }

    void writeLateProofs() throws IOException, InterruptedException {
        while (!late.isEmpty()) {
            late.remove().write();
        }
    }

    /** A line that only tells something. */
    void tell(String fact) {
        lines.add("     " + fact);
    }

    /** For example how often the service answered 503, because too many orders waited. */
    void tellReplies(ClientJournal journal) {
        tell("replies: " + journal.exchanges().stream().flatMap(exchange -> exchange.reply().stream())
                .collect(Collectors.groupingBy(DrillReport::kindOf, TreeMap::new, Collectors.counting())));
    }

    private static String kindOf(Reply reply) {
        return reply instanceof Refused refused ? refused.status() + " " + refused.code()
                : reply.getClass().getSimpleName().toLowerCase(Locale.ROOT);
    }

    void allChecksHaveRun() {
        if (!late.isEmpty()) {
            prove(false, "missing proofs after draining: " + late.size());
        }
        checked = true;
    }

    /** Says why the round could not go on. */
    void endedEarly(Throwable reason) {
        checked = false;
        end = "ended early: " + reason;
    }

    boolean haveAllChecksRun() {
        return checked;
    }

    boolean isGreen() {
        return checked && problems.isEmpty();
    }

    /** Every claim that does not hold, from all checks. */
    List<String> problems() {
        return List.copyOf(problems);
    }

    Path folder() {
        return folder;
    }

    String write() throws IOException {
        String result = (isGreen() ? "GREEN  " : "RED  ") + name + (checked ? "" : ", " + end);
        Files.write(folder.resolve(FILE), Stream.concat(Stream.of(result), lines.stream()).toList());
        return Files.readString(folder.resolve(FILE));
    }
}
