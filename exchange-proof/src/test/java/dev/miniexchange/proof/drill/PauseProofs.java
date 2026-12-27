package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Plays the pause of drill P4 and writes its proof lines into the report. A pause at a moment without work proves
 * nothing. So it comes in the middle of a batch, and after the wake-up the log must show that this batch was refused.
 */
final class PauseProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final Duration TICK = Duration.ofMillis(100);
    private static final Set<Integer> PARTITIONS = Set.of(0, 1, 2, 3);

    /**
     * Eight clients send far more in 25 seconds than the engine can settle in step 6. So they wait while this many
     * orders wait for the engine. It is enough for a few seconds of work.
     */
    private static final long ENOUGH = 300;

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final ServiceProcess first;
    private final ServiceLog firstLog;

    /** The first service stands still from here on, at the latest. */
    private Instant paused;

    /** The first service had them in its hands at the pause, or they had just come. */
    private OpenRequests cutOff;

    /** Those, and what the clients sent to the service while it stood still. It can answer all of them later. */
    private OpenRequests requests;

    /** The partitions whose batch was neither stored nor given up. */
    private List<Integer> openBatches;

    /** The first service stands still until here, at the least. */
    private Instant woken;

    PauseProofs(DrillRound round, JdbcTemplate jdbc, ServiceProcess first) {
        this.round = round;
        this.jdbc = jdbc;
        this.first = first;
        this.firstLog = new ServiceLog(first);
    }

    Instant paused() {
        return paused;
    }

    /** Step 4. The pause comes at the first moment after the chosen one that has a batch and a request under way. */
    void pauseInTheMiddleOfABatch(long seed) throws IOException, InterruptedException {
        OpenRequests.awaitFirstConfirmedOrder(round.journal());
        Instant begin = Instant.now();
        Duration moment = Duration.ofMillis(KillProofs.chooseMoment(seed));
        sendUntil("the moment of the pause", ENOUGH, () -> hasPassed(begin, moment));
        round.holdTraffic(false);
        await("a pause in the middle of a batch").pollInterval(TICK).atMost(LIMIT).until(this::isPausedWithWork);
        round.tell(("paused %d ms after the traffic had begun, chosen by the seed were %d ms: %d requests were cut "
                + "off, and partitions %s were in the middle of a batch").formatted(
                        Duration.between(begin, paused).toMillis(), moment.toMillis(), cutOff.countStillOpen(),
                        openBatches));
        round.tell("commands in Kafka that the first service had not acknowledged at the pause, by partition: "
                + OrderCommandMessages.countUnacknowledged());
    }

    private boolean isPausedWithWork() throws IOException, InterruptedException {
        cutOff = new OpenRequests(round.journal());
        first.pause();
        paused = Instant.now();
        requests = new OpenRequests(round.journal());
        awaitEndOfStatements();
        openBatches = findOpenBatches();
        boolean works = !openBatches.isEmpty() && cutOff.countStillOpen() > 0;
        if (!works) {
            first.wakeUp();
        }
        return works;
    }

    /** PostgreSQL still ends what it got before the pause, maybe a commit. A statement that waits for a lock stays. */
    private void awaitEndOfStatements() {
        await("the last statements of the first service").pollInterval(Duration.ofMillis(5)).atMost(LIMIT)
                .until(() -> jdbc.queryForObject("""
                        SELECT count(*) FROM pg_stat_activity
                        WHERE datname = current_database() AND backend_type = 'client backend' AND state = 'active'
                          AND pid <> pg_backend_pid() AND wait_event_type IS DISTINCT FROM 'Lock'
                        """, Long.class) == 0);
    }

    /** TX-2 locks the row of its partition from its first statement until its end. */
    private List<Integer> findOpenBatches() {
        return jdbc.queryForList("""
                WITH free AS (SELECT partition_id FROM engine_partition FOR UPDATE SKIP LOCKED)
                SELECT partition_id FROM engine_partition WHERE partition_id NOT IN (SELECT partition_id FROM free)
                ORDER BY partition_id
                """, Integer.class);
    }

    /**
     * The clients send there the requests again that the first service has not answered. PostgreSQL ends the open
     * transactions of the first service after 10 seconds, but one that waited for another one only after 20. The second
     * service gets the partition then. So the pause can last longer than the given time.
     */
    void sendToTheSecondService(ServiceProcess second, Duration atLeast) throws IOException, InterruptedException {
        second.awaitReady();
        ServiceLog log = new ServiceLog(second);
        sendUntil("the second service with all partitions and all requests", ENOUGH, () -> hasPassed(paused, atLeast)
                && log.findPartitionsWithEngine().equals(PARTITIONS) && requests.areAnswered());
        round.tell("the second service has answered the %d requests that the pause has cut off and all others that the "
                .formatted(cutOff.findCutOff().size()) + "first one left, %d in all. ".formatted(
                        requests.findCutOff().size()) + "It has confirmed %d orders before the wake-up".formatted(
                                OpenRequests.countConfirmedSince(round.journal(), paused)));
    }

    /** Both engines must have work now. The first one still has its open batches. */
    void wakeUpTheFirstService() throws IOException, InterruptedException {
        Map<Integer, String> owners = OrderCommandMessages.awaitOwners();
        Map<Integer, Long> work = OrderCommandMessages.countUnacknowledged();
        round.prove(owners.values().stream().allMatch(owner -> owner.startsWith("exchange-2-")) && !work.isEmpty(),
                "at the wake-up, the partitions belonged to %s, and the commands without an acknowledgment were %s"
                        .formatted(owners, work));
        String state = first.state();
        woken = Instant.now();
        first.wakeUp();
        long lasted = Duration.between(paused, woken).toMillis();
        round.prove(state.startsWith("T") && lasted >= 20_000, "process %d stood still for %d ms, needed: 20000. "
                .formatted(first.pid(), lasted) + "Its state before the wake-up was " + state);
    }

    /** The clients get room for new orders, also when both engines are slow now. */
    void sendAfterTheWakeUp(Duration time) {
        sendUntil("the end of the traffic", countWaiting() + ENOUGH, () -> hasPassed(woken, time));
        long confirmed = OpenRequests.countConfirmedSince(round.journal(), woken);
        round.prove(confirmed > 0, "orders that the second service has confirmed in the %d ms after the wake-up: %d"
                .formatted(Duration.between(woken, Instant.now()).toMillis(), confirmed));
    }

    private void sendUntil(String end, long enough, Callable<Boolean> isOver) {
        await(end).pollDelay(Duration.ZERO).pollInterval(TICK).atMost(LIMIT).until(() -> {
            round.holdTraffic(countWaiting() >= enough);
            return isOver.call();
        });
    }

    private long countWaiting() {
        return jdbc.queryForObject("SELECT count(*) FROM orders WHERE status = 'ACCEPTED'", Long.class);
    }

    private static boolean hasPassed(Instant begin, Duration time) {
        return Duration.between(begin, Instant.now()).compareTo(time) >= 0;
    }

    /**
     * For the end of step 6. A partition that was between two batches may stay without a refusal, because it had
     * nothing in its hands. An open batch must be refused: its transaction cannot commit any more.
     */
    void proveOpenBatchesWereRefused() throws IOException, InterruptedException {
        long start = System.nanoTime();
        Map<Integer, ServiceLog.Refusal> refusals = firstLog.findRefusals(woken);
        while (!refusals.keySet().containsAll(openBatches) && System.nanoTime() - start < LIMIT.toNanos()) {
            first.runFor(TICK);
            refusals = firstLog.findRefusals(woken);
        }
        for (int partition : PARTITIONS.stream().sorted().toList()) {
            boolean open = openBatches.contains(partition);
            ServiceLog.Refusal refusal = refusals.get(partition);
            round.prove(!open || refusal != null, "partition %d of the first service was %s at the pause. It was %s"
                    .formatted(partition, open ? "in the middle of a batch" : "between two batches",
                            refusal == null ? "not refused after the wake-up" : describe(refusal)));
        }
        proveItIsTheSameProcess();
    }

    private String describe(ServiceLog.Refusal refusal) {
        return "refused %d ms after the wake-up, because %s"
                .formatted(Duration.between(woken, refusal.time()).toMillis(), refusal.reason());
    }

    private void proveItIsTheSameProcess() throws IOException, InterruptedException {
        long inThePause = firstLog.countEntriesBetween(paused, woken);
        round.prove(!first.diesWithin(Duration.ZERO) && inThePause == 0,
                "process %d still runs, its state is %s, and its log has %d entries from the time of the pause"
                        .formatted(first.pid(), first.state(), inThePause));
        tellLateRequests();
        round.tell("at the end, the partitions belong to " + OrderCommandMessages.awaitOwners());
    }

    /** The journal checks these requests like all the others. */
    private void tellLateRequests() throws IOException {
        List<Long> late = firstLog.findOrders(woken);
        long stored = late.stream().filter(order -> jdbc.queryForObject(
                "SELECT count(*) FROM orders WHERE id = ?", Long.class, order) > 0).count();
        round.tell("late work of the first service after the wake-up: %d requests failed. "
                .formatted(firstLog.count(" failed with an unexpected error", woken))
                + "It wanted to store %d orders, and %d of them are stored".formatted(late.size(), stored));
    }
}
