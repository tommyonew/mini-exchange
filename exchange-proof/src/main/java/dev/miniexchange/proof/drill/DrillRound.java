package dev.miniexchange.proof.drill;

import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.proof.audit.AuditRunner;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.replay.ReplayCheck;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatusCode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.web.client.RestClient;

/**
 * One round of the crash drill, section 6.3. The drill calls the steps in their order and brings the failure itself.
 * At the end, the folder of the round has the report and the log of each service. After a red round it also has the
 * tables and the client journal, because the next round deletes them.
 */
@Slf4j
public final class DrillRound implements AutoCloseable {

    private static final List<String> DRILL_SETTINGS =
            List.of("--exchange.sweeper.tick=2s", "--exchange.sweeper.cut-off=10s");
    private static final String REPORT = "report.txt";
    private static final int CLIENTS = 8;

    /** Longer than the 3 seconds after which the service answers 500, when it gets no connection to PostgreSQL. */
    private static final Duration REPLY_LIMIT = Duration.ofSeconds(5);
    private static final Duration PAUSE = Duration.ofMillis(100);
    private static final Duration TRAFFIC_AFTER_THE_RESTART = Duration.ofSeconds(2);
    private static final Duration DRAIN_LIMIT = Duration.ofSeconds(60);

    /** For one deposit, and for the traffic that a round needs. Normally each takes far less than 2 seconds. */
    private static final Duration STEP_LIMIT = Duration.ofSeconds(60);

    private static final String COUNT_TRADES = "SELECT count(*) FROM trade";
    private static final String COUNT_CANCELS = """
            SELECT count(*) FROM orders o JOIN processed_event p ON p.event_id = 'CANCEL:' || o.id
            WHERE o.status = 'CANCELLED'
            """;

    /** Without this much, a round proves nothing. */
    private record Needed(String what, int atLeast, LongSupplier count) {

        boolean isMissing() {
            return count.getAsLong() < atLeast;
        }

        @Override
        public String toString() {
            return what + ": " + count.getAsLong() + ", needed: " + atLeast;
        }
    }

    /** Far below a normal round, which has about 1,300 orders, 900 trades and 60 cancels. */
    private final List<Needed> needed = List.of(new Needed("confirmed orders", 100, this::confirmedOrders),
            new Needed("trades", 50, () -> count(COUNT_TRADES)),
            new Needed("cancels that worked", 5, () -> count(COUNT_CANCELS)));

    private final ClientJournal journal = new ClientJournal();
    private final TrafficClient client =
            new TrafficClient(() -> lastService().address(), journal, REPLY_LIMIT, PAUSE);
    private final List<ServiceProcess> services = new CopyOnWriteArrayList<>();
    private final List<String> lines = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private final Infrastructure infrastructure;
    private final JdbcTemplate jdbc;
    private final String name;
    private final long seed;
    private final Path folder;
    private Instant lastStart;
    private boolean checked;
    private String end = "not finished";

    /** The round gets a folder of its own in the given one. From now on it has a report, which is red until the end. */
    public DrillRound(Path reports, String drill, long seed, Infrastructure infrastructure) throws IOException {
        this.infrastructure = infrastructure;
        this.jdbc = new JdbcTemplate(infrastructure.database());
        this.name = drill + ", seed " + seed;
        this.seed = seed;
        String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        folder = reports.resolve(time + "-" + drill + "-seed" + seed);
        Files.createDirectories(folder);
        writeReport();
    }

    /** Step 1. */
    public void clear() throws IOException, ExecutionException, InterruptedException {
        ServiceProcess.requireNone();
        infrastructure.clear();
    }

    /** Steps 2 and 5. Returns before the service is ready. From now on, the clients send to this one. */
    public ServiceProcess startService(String... settings) throws IOException {
        Path log = folder.resolve("service-" + (services.size() + 1) + ".log");
        lastStart = Instant.now();
        services.add(ServiceProcess.start(log,
                Stream.concat(DRILL_SETTINGS.stream(), Stream.of(settings)).toArray(String[]::new)));
        return lastService();
    }

    /** Steps 2 and 3: gives the accounts their cash and shares, and starts the clients. */
    public void startTraffic() throws IOException, InterruptedException {
        deposit(OrderGenerator.deposits());
        client.start(IntStream.range(0, CLIENTS).mapToObj(number -> new OrderGenerator(seed, number)).toList());
    }

    /** A drill can give more than the usual cash and shares, before it starts the traffic. */
    public void deposit(List<DepositRequest> deposits) throws IOException, InterruptedException {
        lastService().awaitReady();
        RestClient http = RestClient.create(lastService().address().toString());
        for (DepositRequest deposit : deposits) {
            waitUntil(deposit, () -> isStored(http, deposit));
        }
    }

    /** After a 500 nobody knows what is stored. So the same deposit goes out again, as section 5.2 says for orders. */
    private static boolean isStored(RestClient http, DepositRequest deposit) {
        return http.post().uri("/internal/api/v1/deposits").body(deposit).retrieve()
                .onStatus(HttpStatusCode::is5xxServerError, (request, response) -> { })
                .toBodilessEntity().getStatusCode().is2xxSuccessful();
    }

    /** Waits until the traffic is enough for the checks. With slow containers, that takes longer. */
    public void awaitEnoughTraffic() throws InterruptedException {
        waitUntil(needed, () -> needed.stream().noneMatch(Needed::isMissing));
    }

    private void waitUntil(Object what, BooleanSupplier done) throws InterruptedException {
        long start = System.nanoTime();
        while (!done.getAsBoolean()) {
            if (lastService().diesWithin(PAUSE) || System.nanoTime() - start > STEP_LIMIT.toNanos()) {
                throw new IllegalStateException("Waited in vain for " + what + ". The service: " + lastService());
            }
        }
    }

    /** Step 5: the clients go on for a while after the restart. */
    public void continueTraffic() throws IOException, InterruptedException {
        lastService().awaitReady();
        lastService().diesWithin(TRAFFIC_AFTER_THE_RESTART);
    }

    /** Writes one line of the report. A claim that does not hold makes the round red. */
    public void prove(boolean holds, String claim) {
        lines.add((holds ? "ok   " : "RED  ") + claim);
        if (!holds) {
            problems.add(claim);
        }
    }

    /** Ends the traffic, then steps 6 and 7. */
    public void check() throws ExecutionException, InterruptedException {
        client.close();
        long end = System.nanoTime();
        Database now = drain();
        boolean drained = now.pendingCommands() == 0;
        prove(drained, "pending commands %d ms after the traffic: %d".formatted(
                Duration.ofNanos(System.nanoTime() - end).toMillis(), now.pendingCommands()));
        prove(!lastService().diesWithin(Duration.ZERO), "last service: " + lastService());
        JournalCheck check = new JournalCheck(journal, () -> now);
        proveNothingFound("audit",
                new AuditRunner(jdbc, new DataSourceTransactionManager(jdbc.getDataSource())).audit());
        proveNothingFound("journal", drained ? check.checkAfterDraining() : check.checkBeforeDraining());
        proveNothingFound("replay", new ReplayCheck(jdbc.getDataSource()).replay());
        needed.forEach(minimum -> prove(!minimum.isMissing(), minimum.toString()));
        lines.add("     first command after the last start: " + timeUntilTheEngineWentOn());
        checked = true;
    }

    /** Every claim that does not hold, from all checks. */
    public List<String> problems() {
        return List.copyOf(problems);
    }

    /** Step 6. A request that its client gave up can come later. So the checks get the moment that was drained. */
    private Database drain() throws InterruptedException {
        long start = System.nanoTime();
        Database now = Database.read(jdbc.getDataSource());
        while (now.pendingCommands() > 0 && System.nanoTime() - start < DRAIN_LIMIT.toNanos()
                && !lastService().diesWithin(PAUSE)) {
            now = Database.read(jdbc.getDataSource());
        }
        return now;
    }

    /** The start of the service, and the wait until Kafka gives it the partitions (trap T7). */
    private String timeUntilTheEngineWentOn() {
        Timestamp start = Timestamp.from(lastStart);
        return jdbc.queryForObject("""
                SELECT COALESCE(round(extract(epoch FROM min(processed_at) - ?) * 1000) || ' ms', 'none')
                FROM processed_event WHERE processed_at > ?
                """, String.class, start, start);
    }

    private void proveNothingFound(String check, List<?> findings) {
        prove(findings.isEmpty(), check + ": " + findings);
    }

    private long count(String sql) {
        return jdbc.queryForObject(sql, Long.class);
    }

    /** A repeat of an order gets the same id, so it counts once. */
    private long confirmedOrders() {
        return journal.exchanges().stream().filter(exchange -> exchange.request() instanceof Place)
                .flatMap(exchange -> exchange.reply().stream()).filter(Stored.class::isInstance)
                .map(reply -> ((Stored) reply).order().orderId()).distinct().count();
    }

    private ServiceProcess lastService() {
        return services.get(services.size() - 1);
    }

    /** Says in the report why the round could not go on. */
    void endedEarly(Throwable reason) {
        checked = false;
        end = "ended early: " + reason;
    }

    ClientJournal journal() {
        return journal;
    }

    Path folder() {
        return folder;
    }

    /** Leaves no client and no service behind, however the round ended. Then it writes the report. */
    @Override
    public void close() throws IOException, ExecutionException, InterruptedException {
        services.forEach(service -> lines.add("     service: " + service));
        try {
            client.close();
        } finally {
            for (ServiceProcess service : services) {
                service.close();
            }
            writeReport();
            log.info("{}", Files.readString(folder.resolve(REPORT)));
            saveEvidence();
        }
    }

    private boolean isGreen() {
        return checked && problems.isEmpty();
    }

    private void writeReport() throws IOException {
        String result = (isGreen() ? "GREEN  " : "RED  ") + name + (checked ? "" : ", " + end);
        Files.write(folder.resolve(REPORT), Stream.concat(Stream.of(result), lines.stream()).toList());
    }

    /** The next round deletes the tables. */
    private void saveEvidence() throws IOException, InterruptedException {
        if (!isGreen()) {
            Files.write(folder.resolve("journal.txt"), journal.exchanges().stream().map(Exchange::toString).toList());
            Files.writeString(folder.resolve("tables.sql"), infrastructure.dumpTables());
        }
    }
}
