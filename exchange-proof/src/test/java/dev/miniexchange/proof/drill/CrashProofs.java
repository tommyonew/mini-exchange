package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

/**
 * Writes the proof lines of one crash into the report. Before the restart they show that the crash came at its point,
 * not one step earlier and not one step later. After the restart they show what repaired it, section 5.5. Without them
 * a round proves little, because the sweeper and the repeats of the clients also hide most other crashes.
 */
final class CrashProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final Pattern LIST = Pattern.compile("\\[(.*)]");
    private static final Pattern PARTITION = Pattern.compile("partition (\\d+)");

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final Point point;

    /** The call that died, in the words of the CrashAspect. */
    private final String call;

    /** What the transaction of this call had written and not committed. The aspect asked for it just before the end. */
    private final List<String> openRows;

    /** For K3 to K6: the commands of the call, for example PLACE:950. */
    private final List<String> commands;

    /** For K1 and K2: what is stored for the request before the restart. */
    private final List<String> order;

    /** For K4 to K7: the partition of the call, and where it stands before the restart. */
    private final int partition;
    private final long lastSeq;
    private final long epoch;

    /** The service must be dead. */
    CrashProofs(DrillRound round, JdbcTemplate jdbc, Point point, String crash) {
        this.round = round;
        this.jdbc = jdbc;
        this.point = point;
        awaitEndOfTransactions(jdbc);
        int end = crash.indexOf(CrashAspect.OPEN_ROWS);
        call = crash.substring(0, end);
        openRows = toList(crash.substring(end));
        commands = findCommands();
        order = findOrder();
        Matcher number = PARTITION.matcher(crash);
        partition = number.find() ? Integer.parseInt(number.group(1)) : 0;
        lastSeq = number("SELECT last_seq FROM engine_partition WHERE partition_id = ?", partition);
        epoch = number("SELECT epoch FROM engine_partition WHERE partition_id = ?", partition);
    }

    /** A commit that went out just before the crash can still be under way. */
    static void awaitEndOfTransactions(JdbcTemplate jdbc) {
        await("the end of all transactions").atMost(LIMIT).until(() -> jdbc.queryForObject("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND state <> 'idle' AND pid <> pg_backend_pid()
                """, Long.class) == 0);
    }

    /** From the text of a list, for example "commands [17, 18]". A command that is in a batch twice comes once. */
    static List<String> toList(String text) {
        return toMessages(text).stream().distinct().toList();
    }

    /** The same list, with each copy of a command. */
    static List<String> toMessages(String text) {
        Matcher list = LIST.matcher(text);
        return list.find() ? Stream.of(list.group(1).split(", ")).filter(part -> !part.isEmpty()).toList() : List.of();
    }

    private List<String> findCommands() {
        return switch (point) {
            case K3 -> jdbc.queryForList("SELECT event_id FROM outbox WHERE id = ANY (?::bigint[]) ORDER BY id",
                    String.class, "{" + String.join(",", toList(call)) + "}");
            case K4, K5 -> openRows.stream().filter(row -> row.contains(" as number "))
                    .map(row -> row.substring(0, row.indexOf(' '))).toList();
            case K6 -> toList(call);
            default -> List.of();
        };
    }

    void beforeTheRestart(int calls) {
        round.prove(isRightMoment(), "died at call %d of %s: %s%s%s".formatted(calls, point, call,
                CrashAspect.OPEN_ROWS, openRows));
        if (!openRows.isEmpty()) {
            round.prove(keepStored(openRows).isEmpty(), "stored of them before the restart: " + keepStored(openRows));
        }
        switch (point) {
            case K1 -> round.prove(order.isEmpty(), "of the request, stored before the restart: " + order);
            case K2 -> proveOrderStored(calls);
            case K3 -> proveSentButNotMarked();
            case K4, K5 -> proveDeliveryAgain();
            case K6 -> {
                round.prove(findProcessed().size() == commands.size(), "stored before the restart: " + findProcessed());
                proveDeliveryAgain();
            }
            case K7 -> proveBookLoaded();
        }
    }

    /** The open rows show how far the transaction had come. After its commit there are none. */
    private boolean isRightMoment() {
        return switch (point) {
            case K1 -> openRows.size() == 1 && isOpen("order ");
            case K2 -> openRows.isEmpty();
            case K3, K6 -> openRows.isEmpty() && !commands.isEmpty();
            case K4 -> !commands.isEmpty() && isOpen("trade ") && !isOpen("ledger ");
            case K5 -> !commands.isEmpty() && isOpen("partition ");
            case K7 -> openRows.size() == 1 && isOpen("partition ");
        };
    }

    private boolean isOpen(String kind) {
        return openRows.stream().anyMatch(row -> row.startsWith(kind));
    }

    /**
     * For the number of orders, the lower limit is the proof: each call that was counted has stored its order. The
     * other clients go on until the process is really dead, and with a slow disk that takes time. So the upper limit is
     * wide. It only shows that the crash came near its call.
     */
    private void proveOrderStored(int calls) {
        long orders = number("SELECT count(*) FROM orders");
        round.prove(orders >= calls && orders < 2L * calls,
                "crash at K2 after " + calls + " new orders, stored are " + orders);
        round.prove(order.size() == 1 && order.get(0).matches("order \\d+"),
                "died: " + call + ". Stored with hold and command before the restart: " + order);
    }

    private void proveSentButNotMarked() {
        List<String> unsent = keepStored(commands.stream().map("command %s unsent"::formatted).toList());
        List<Integer> copies = OrderCommandMessages.findOffsets(commands).stream().map(List::size).toList();
        round.prove(unsent.size() == commands.size() && !copies.contains(0),
                "before the restart, stored are " + unsent + ", and the numbers of their messages are " + copies);
    }

    /**
     * Kafka goes on where the engine has acknowledged, and that must be exactly at this batch. A batch before that
     * place comes back only by the sweeper. One behind it shows that older batches were never acknowledged.
     */
    private void proveDeliveryAgain() {
        NavigableMap<Long, String> messages = OrderCommandMessages.findCommands(partition);
        long next = OrderCommandMessages.findNextOffset(partition);
        List<String> acknowledged = List.copyOf(messages.headMap(next).values());
        List<String> waiting = List.copyOf(messages.tailMap(next).values());
        List<String> batch = point == Point.K6 ? toMessages(call) : commands;
        round.prove(comesNext(point, batch, acknowledged, waiting),
                "Kafka delivers %s again: from offset %d on it has %s".formatted(batch, next,
                        findNext(point, batch.size(), acknowledged, waiting)));
    }

    /**
     * Whether the engine goes on with this batch. The other two lists are all messages of its partition. A batch that
     * dies has settled something, so at least one of its commands has no copy that was acknowledged before. When all of
     * them have one, the batch itself was acknowledged too early, and its second copies wait.
     */
    static boolean comesNext(Point point, List<String> batch, List<String> acknowledged, List<String> waiting) {
        List<String> next = findNext(point, batch.size(), acknowledged, waiting);
        boolean same = point == Point.K6 ? next.equals(batch) : Set.copyOf(next).equals(Set.copyOf(batch));
        return same && !acknowledged.containsAll(batch);
    }

    /**
     * What waits first in the partition of the batch, in the words of its crash line. The sweeper can send a command
     * twice, and the batch can have the second copy after an older one has settled the command. The line of K6 names
     * every message. Those of K4 and K5 name only what the batch has settled, so there the second copies are left out.
     */
    static List<String> findNext(Point point, int count, List<String> acknowledged, List<String> waiting) {
        Stream<String> next = point == Point.K6 ? waiting.stream()
                : waiting.stream().filter(command -> !acknowledged.contains(command)).distinct();
        return next.limit(count).toList();
    }

    /** Without live orders, there would be no book to build. */
    private void proveBookLoaded() {
        long live = number("""
                SELECT count(*) FROM orders o JOIN instrument i ON i.symbol = o.symbol
                WHERE i.partition_id = ? AND o.status IN ('OPEN', 'PARTIALLY_FILLED')
                """, partition);
        round.prove(live > 0 && call.contains(" " + live + " live orders"),
                "live orders of partition " + partition + " before the restart: " + live);
    }

    /** When the traffic runs again. */
    void afterTheRestart(ServiceProcess service) throws IOException {
        switch (point) {
            case K1, K2 -> proveReplies();
            case K3 -> proveSentTwice();
            case K4, K5 -> proveBatchStoredAgain();
            case K6 -> proveDuplicatesSkipped(service);
            case K7 -> provePartitionGoesOn();
        }
    }

    /** At K1, the repeat of the client makes the order. At K2 it must get the one that was there before the restart. */
    private void proveReplies() {
        await("a reply for " + call).atMost(LIMIT).until(() -> CrashPointDrill.replies(round.journal(), call).stream()
                .anyMatch(reply -> reply.startsWith("order")));
        List<String> expected = point == Point.K1 ? findOrder() : order;
        List<String> told = CrashPointDrill.replies(round.journal(), call);
        round.prove(expected.size() == 1 && told.equals(List.of("Unknown", expected.get(0))),
                "its client was told: " + told + ", and stored with hold and command is " + expected);
    }

    private void proveSentTwice() {
        awaitProcessed();
        await("the relay").atMost(LIMIT).until(() ->
                keepStored(commands.stream().map("command %s sent"::formatted).toList()).size() == commands.size());
        List<Integer> copies = OrderCommandMessages.findOffsets(commands).stream().map(List::size).toList();
        round.prove(copies.stream().allMatch(number -> number >= 2),
                "after the restart, the numbers of their messages are " + copies + ", processed: " + findProcessed());
    }

    /** The same commands get the same numbers, and they make the same trades. */
    private void proveBatchStoredAgain() {
        awaitProcessed();
        List<String> expected = openRows.stream()
                .filter(row -> !row.startsWith("order ") && !row.startsWith("partition ")).toList();
        round.prove(keepStored(expected).equals(expected),
                "of the numbers, trades and postings, stored after the restart: " + keepStored(expected));
    }

    /**
     * The counter starts at 0 with each process. When a later command is stored, the old ones have come again. All of
     * them can be in one batch, and the service counts a batch only after its commit.
     */
    private void proveDuplicatesSkipped(ServiceProcess service) throws IOException {
        awaitProgress();
        double duplicates = LateNumber.await(commands.size(), LIMIT,
                () -> readCounter(service.address(), "exchange.commands?tag=result:duplicate"));
        round.prove(duplicates >= commands.size(), "duplicates after the restart: " + duplicates);
    }

    static double readCounter(URI service, String name) {
        return RestClient.create(service.toString()).get().uri("/actuator/metrics/" + name).retrieve()
                .body(JsonNode.class).at("/measurements/0/value").asDouble();
    }

    private void provePartitionGoesOn() {
        awaitProgress();
        long now = number("SELECT epoch FROM engine_partition WHERE partition_id = ?", partition);
        round.prove(now > epoch, "partition %d goes on: before the restart in epoch %d, now in epoch %d"
                .formatted(partition, epoch, now));
    }

    private void awaitProgress() {
        await("a new batch of partition " + partition).atMost(LIMIT).until(() ->
                number("SELECT last_seq FROM engine_partition WHERE partition_id = ?", partition) > lastSeq);
    }

    private void awaitProcessed() {
        await("the commands " + commands).atMost(LIMIT).until(() -> findProcessed().size() == commands.size());
    }

    private List<String> findProcessed() {
        return findRows().stream().filter(row -> commands.contains(row.replaceFirst(" as number .*", ""))).toList();
    }

    private List<String> keepStored(List<String> rows) {
        return rows.stream().filter(findRows()::contains).toList();
    }

    private List<String> findRows() {
        return jdbc.queryForList(CrashAspect.FIND_ROWS, String.class);
    }

    private long number(String sql, Object... values) {
        return jdbc.queryForObject(sql, Long.class, values);
    }

    /** What TX-1 has stored for the request. */
    private List<String> findOrder() {
        return jdbc.queryForList("""
                SELECT 'order ' || o.id || CASE WHEN h.ref IS NULL OR x.id IS NULL THEN ' without its rest' ELSE '' END
                FROM orders o
                LEFT JOIN ledger_txn h ON h.ref = 'HOLD:' || o.id
                LEFT JOIN outbox x ON x.event_id = 'PLACE:' || o.id
                WHERE 'client order id ' || o.client_order_id || ' of account ' || o.account_id = ?
                """, String.class, call);
    }
}
