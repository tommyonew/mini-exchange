package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.io.IOException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Writes the proof lines of a kill at a random moment into the report, section 6.3. A kill at a moment without work
 * proves nothing. So the lines show the work that it has cut off.
 */
final class KillProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    /** In milliseconds. Step 3 of a round: the clients send for about three seconds before the failure. */
    private static final int TRAFFIC = 3_000;

    private static final Set<Integer> PARTITIONS = Set.of(0, 1, 2, 3);
    private static final int ORDERS_WITHOUT_KAFKA = 200;
    private static final int ORDERS_ONLY_IN_KAFKA = 10;

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final int moment;

    /** All requests before this one had their reply before the kill. */
    private int firstOpenRequest;
    private List<Integer> openRequests;
    private Instant begin;
    private Instant killed;

    /** For P3: the place commands of the orders that the engine did not know when Kafka lost its data. */
    private List<String> onlyInKafka;

    /** The seed chooses the moment, anywhere in the time of the traffic. */
    KillProofs(DrillRound round, JdbcTemplate jdbc, long seed) {
        this.round = round;
        this.jdbc = jdbc;
        Random random = new Random(seed);
        // The first number is nearly the same for every eighth seed.
        random.nextInt(TRAFFIC);
        moment = random.nextInt(TRAFFIC);
    }

    /**
     * Step 4. The kill returns how its victim has ended. The traffic has begun with the first confirmed order, and in
     * P1 with the last of the four engines.
     */
    void kill(ServiceProcess service, Callable<String> kill) throws Exception {
        await("the first confirmed order").atMost(LIMIT).until(() -> !findRequests(Stored.class::isInstance).isEmpty());
        begin = Instant.now();
        service.runFor(Duration.ofMillis(moment));
        List<Exchange> before = round.journal().exchanges();
        openRequests = IntStream.range(0, before.size())
                .filter(number -> before.get(number).reply().isEmpty()).boxed().toList();
        firstOpenRequest = openRequests.stream().findFirst().orElse(before.size());
        String end = kill.call();
        killed = Instant.now();
        assertThat(end).as("the end after the kill").contains("exit code 137");
    }

    private String describeKill() {
        return "killed %d ms after the traffic had begun, chosen by the seed were %d ms: "
                .formatted(Duration.between(begin, killed).toMillis(), moment);
    }

    /** For R. The kill of a process takes no time, so the requests that were open just before it were under way. */
    void proveWorkWasCutOff() {
        List<Exchange> now = round.journal().exchanges();
        Set<Request> cutOff = openRequests.stream().map(now::get)
                .filter(exchange -> exchange.reply().filter(KillProofs::isCutOff).isPresent())
                .map(Exchange::request).collect(Collectors.toSet());
        awaitAnswers(cutOff);
        Map<Integer, Long> waiting = countWaitingOrders();
        round.prove(!cutOff.isEmpty() || !waiting.isEmpty(), describeKill()
                + "%d requests were under way, got no reply and were answered later, and %s"
                        .formatted(cutOff.size(), describe(waiting)));
    }

    /**
     * For P1. The service lives and its clients go on to send, so a request that failed does not show that the kill has
     * hit any work. Only the orders that the engine had not settled yet show it.
     */
    void proveOrdersWaited() {
        Map<Integer, Long> waiting = countWaitingOrders();
        round.prove(!waiting.isEmpty(), describeKill() + describe(waiting));
        Set<Request> failed = findRequests(Unknown.class::isInstance);
        awaitAnswers(failed);
        round.tell("%d requests failed, at the kill or while PostgreSQL was away, and were answered later"
                .formatted(failed.size()));
    }

    /** This needs a service that is ready, because the clients send these requests again until they get an answer. */
    private void awaitAnswers(Set<Request> requests) {
        await("an answer to each of " + requests).atMost(LIMIT)
                .until(() -> findRequests(reply -> !(reply instanceof Unknown)).containsAll(requests));
    }

    /** By partition. A partition without such an order is left out. */
    private Map<Integer, Long> countWaitingOrders() {
        Map<Integer, Long> waiting = new TreeMap<>();
        jdbc.query("""
                SELECT i.partition_id, count(*) FROM orders o JOIN instrument i ON i.symbol = o.symbol
                WHERE o.accepted_at < ? AND (o.processed_at IS NULL OR o.processed_at > ?)
                GROUP BY i.partition_id
                """, row -> {
                    waiting.put(row.getInt(1), row.getLong(2));
                }, Timestamp.from(killed), Timestamp.from(killed));
        return waiting;
    }

    private static String describe(Map<Integer, Long> waiting) {
        return "%d orders waited for the engine, by partition %s"
                .formatted(waiting.values().stream().mapToLong(Long::longValue).sum(), waiting);
    }

    /**
     * Rule 3, for a service that is dead. The sweeper would also bring back a command that was acknowledged too early,
     * and after the restart nobody could see it.
     */
    void proveKafkaHasEveryCommandWithoutEffect() {
        CrashProofs.awaitEndOfTransactions(jdbc);
        List<String> commands = new ArrayList<>();
        List<Integer> partitions = new ArrayList<>();
        jdbc.query("""
                SELECT x.event_id, x.partition_id FROM outbox x JOIN orders o ON o.id = x.order_id
                WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED') AND x.published_at IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
                """, row -> {
                    commands.add(row.getString("event_id"));
                    partitions.add(row.getInt("partition_id"));
                });
        List<Long> next = IntStream.range(0, 4).mapToObj(OrderCommandMessages::findNextOffset).toList();
        List<List<Long>> copies = OrderCommandMessages.findOffsets(commands);
        List<String> missing = IntStream.range(0, commands.size()).filter(number -> copies.get(number).stream()
                .noneMatch(offset -> offset >= next.get(partitions.get(number)))).mapToObj(commands::get).toList();
        round.prove(missing.isEmpty(), "%d commands were sent and had no effect before the restart. Kafka delivers "
                .formatted(commands.size()) + "them again, except " + missing);
    }

    /** For P1. PostgreSQL was dead at the end of the kill. So whatever has a later time was stored after its return. */
    void awaitNextCommand() {
        awaitEngine("PostgreSQL", "SELECT min(processed_at) FROM processed_event WHERE processed_at > ?");
    }

    /**
     * For P2. Without Kafka, the engine can still settle commands that it got before the kill. An order that was
     * accepted after the kill can only reach it through the Kafka that is back.
     */
    void awaitNextOrder() {
        awaitEngine("Kafka", "SELECT min(processed_at) FROM orders WHERE accepted_at > ?");
    }

    /** After the failure, the same service goes on. Nobody has started it again. */
    private void awaitEngine(String container, String findFirst) {
        Instant healthy = Instant.now();
        Timestamp first = await("the engine after the return of " + container).atMost(LIMIT).until(
                () -> jdbc.queryForObject(findFirst, Timestamp.class, Timestamp.from(killed)), Objects::nonNull);
        round.tell("%s was healthy again %d ms after the kill, and the engine went on %d ms after the kill".formatted(
                container, millisAfterTheKill(healthy), millisAfterTheKill(first.toInstant())));
    }

    private long millisAfterTheKill(Instant time) {
        return Duration.between(killed, time).toMillis();
    }

    /** For P1, before the kill. An engine that did not exist yet cannot be dropped. */
    void awaitAllEngines(ServiceProcess service) {
        await("the engines of all partitions").atMost(LIMIT)
                .until(() -> new ServiceLog(service).findPartitionsWithNewEngine(Instant.EPOCH).equals(PARTITIONS));
    }

    /**
     * Section 5.5: after an error, the engine of a partition is dropped and built again. This needs a drained system,
     * because a partition gets its new engine with its next batch.
     */
    void proveEnginesWereBuiltAgain(ServiceProcess service) throws IOException {
        ServiceLog log = new ServiceLog(service);
        Set<Integer> again = log.findPartitionsWithNewEngine(killed);
        round.prove(again.equals(PARTITIONS), "partitions with a new engine after the kill: %s, engines in all: %d"
                .formatted(again, log.countEngines()));
    }

    /** For P2. The number is a small part of what the outbox can hold, and enough for the proof. */
    void awaitOrdersAfterTheKill() {
        await("orders without Kafka").atMost(LIMIT).until(() -> countConfirmedAfterTheKill() >= ORDERS_WITHOUT_KAFKA);
    }

    /** Kafka must still be away. */
    void proveOrdersWereConfirmedAfterTheKill() {
        long confirmed = countConfirmedAfterTheKill();
        long unsent = count("SELECT count(*) FROM outbox WHERE published_at IS NULL");
        round.prove(confirmed > 0 && unsent >= confirmed, describeKill()
                + "%d orders were confirmed without Kafka, and %d commands wait in the outbox"
                        .formatted(confirmed, unsent));
    }

    /** The service and this drill have the same clock. */
    private long countConfirmedAfterTheKill() {
        return round.journal().exchanges().stream().flatMap(exchange -> exchange.reply().stream())
                .filter(Stored.class::isInstance).map(reply -> ((Stored) reply).order())
                .filter(order -> order.acceptedAt().isAfter(killed)).map(OrderResponse::orderId).distinct().count();
    }

    /** The service must go on until the given time after the kill. */
    void runUntil(ServiceProcess service, Duration afterTheKill) throws InterruptedException {
        while (millisAfterTheKill(Instant.now()) < afterTheKill.toMillis()) {
            service.runFor(afterTheKill.minusMillis(millisAfterTheKill(Instant.now())));
        }
    }

    /** Just before the new start. The caller gives the time of section 6.3, also when it has waited shorter. */
    void proveAway(String container, Duration needed) {
        long away = millisAfterTheKill(Instant.now());
        round.prove(away >= needed.toMillis(), "%s was away for %d ms before its new start, needed: %d"
                .formatted(container, away, needed.toMillis()));
    }

    /** Section 5.5: after a standstill, Kafka can shut out the consumers. The health check says DOWN in this time. */
    void tellShutOuts(ServiceProcess service) throws IOException {
        List<OffsetDateTime> away = new ServiceLog(service).findTimes("Kafka has shut out a consumer");
        List<OffsetDateTime> back = new ServiceLog(service).findTimes("consumers are back in the consumer group");
        round.tell(away.isEmpty() ? "Kafka has shut out no consumer"
                : "Kafka has shut out a consumer. The health check said DOWN from %s until %s".formatted(away, back));
    }

    /** For P3. The relay has sent more orders than the engine has settled. */
    void awaitSentOrders() {
        await("orders that are only in Kafka").atMost(LIMIT)
                .until(() -> findSentOrders().size() >= ORDERS_ONLY_IN_KAFKA);
    }

    private List<String> findSentOrders() {
        return jdbc.queryForList("""
                SELECT x.event_id FROM outbox x JOIN orders o ON x.event_id = 'PLACE:' || o.id
                WHERE o.status = 'ACCEPTED' AND x.published_at IS NOT NULL
                """, String.class);
    }

    /** The service must be dead. */
    void findOrdersOnlyInKafka() {
        CrashProofs.awaitEndOfTransactions(jdbc);
        onlyInKafka = findSentOrders();
    }

    void proveKafkaIsEmpty() {
        Set<String> topics = OrderCommandMessages.findTopics();
        round.prove(topics.isEmpty(), "topics of Kafka after the loss of its data: " + topics);
    }

    /** They were marked as sent. So without the sweeper, the new Kafka never gets a message for them. */
    void proveOrdersWereSentAgain(ServiceProcess next) throws IOException {
        long back = OrderCommandMessages.findOffsets(onlyInKafka).stream().filter(copies -> !copies.isEmpty()).count();
        long again = next.commandsSentAgain();
        round.prove(!onlyInKafka.isEmpty() && back == onlyInKafka.size() && again >= back, describeKill()
                + "%d orders had their only message in the lost data, %d of them have a new one, and the sweeper has "
                        .formatted(onlyInKafka.size(), back) + "sent %d commands again".formatted(again));
    }

    private long count(String sql, Object... values) {
        return jdbc.queryForObject(sql, Long.class, values);
    }

    /** Without a connection, a request was not sent. */
    private static boolean isCutOff(Reply reply) {
        return reply instanceof Unknown unknown && !unknown.reason().contains("ConnectException");
    }

    /** The different requests with such a reply. Those that had their reply before the kill are left out. */
    private Set<Request> findRequests(Predicate<Reply> which) {
        return round.journal().exchanges().stream().skip(firstOpenRequest)
                .filter(exchange -> exchange.reply().filter(which).isPresent())
                .map(Exchange::request).collect(Collectors.toSet());
    }
}
