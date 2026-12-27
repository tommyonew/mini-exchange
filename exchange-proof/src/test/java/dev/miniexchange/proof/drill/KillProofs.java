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
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Writes the proof lines of a kill at a random moment into the report, section 6.3. A kill at a moment without work
 * proves nothing. So the lines show the work that it has cut off.
 */
final class KillProofs {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    /** In milliseconds. Step 3 of a round: the clients send for about three seconds before the failure. */
    private static final int TRAFFIC = 3_000;

    private static final int ORDERS_WITHOUT_KAFKA = 200;
    private static final int ORDERS_ONLY_IN_KAFKA = 10;

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final int moment;

    /** All requests before this one had their reply before the kill. */
    private int firstOpenRequest;
    private Instant firstOrder;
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

    /** Step 4. The kill returns how its victim has ended. The traffic begins with the first confirmed order. */
    void kill(ServiceProcess service, Callable<String> kill) throws Exception {
        await("the first confirmed order").atMost(LIMIT).until(() -> !findRequests(Stored.class::isInstance).isEmpty());
        firstOrder = Instant.now();
        service.runFor(Duration.ofMillis(moment));
        List<Exchange> before = round.journal().exchanges();
        firstOpenRequest = (int) before.stream().takeWhile(exchange -> exchange.reply().isPresent()).count();
        String end = kill.call();
        killed = Instant.now();
        assertThat(end).as("the end after the kill").contains("exit code 137");
    }

    private String describeKill() {
        return "killed %d ms after the first order, chosen by the seed were %d ms: "
                .formatted(Duration.between(firstOrder, killed).toMillis(), moment);
    }

    /** This needs a service that is ready, because the clients send these requests again until they get an answer. */
    void proveWorkWasCutOff() {
        Set<Request> cutOff = findRequests(KillProofs::isCutOff);
        await("an answer to each of " + cutOff).atMost(LIMIT)
                .until(() -> findRequests(reply -> !(reply instanceof Unknown)).containsAll(cutOff));
        long waiting = count("""
                SELECT count(*) FROM orders WHERE accepted_at < ? AND (processed_at IS NULL OR processed_at > ?)
                """, Timestamp.from(killed), Timestamp.from(killed));
        round.prove(!cutOff.isEmpty() || waiting > 0, describeKill()
                + "%d requests got no reply and were answered later, and %d orders waited for the engine"
                        .formatted(cutOff.size(), waiting));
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

    /** Rule 12. Without these settings, a kill of PostgreSQL would prove nothing. */
    void proveCommitsAreDurable() {
        List<String> settings = Stream.of("fsync", "synchronous_commit", "full_page_writes")
                .map(name -> name + " " + jdbc.queryForObject("SHOW " + name, String.class)).toList();
        round.prove(settings.equals(List.of("fsync on", "synchronous_commit on", "full_page_writes on")),
                "settings of PostgreSQL: " + settings);
    }

    /** After the failure, the same service settles commands again. Nobody has started it again. */
    void awaitNextCommand(String container) {
        Instant healthy = Instant.now();
        await("a command after the new start of " + container).atMost(LIMIT).until(() -> count(
                "SELECT count(*) FROM processed_event WHERE processed_at > ?", Timestamp.from(healthy)) > 0);
        round.tell("%s was healthy again %d ms after the kill, and the engine went on %d ms later".formatted(container,
                Duration.between(killed, healthy).toMillis(), Duration.between(healthy, Instant.now()).toMillis()));
    }

    /** Section 5.5: after an error, the engine of a partition is dropped. So there are more than the first four. */
    void tellEngines(ServiceProcess service) throws IOException {
        round.tell("engines that the service has built: " + service.findLines(" has a new engine in epoch ").size());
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

    /** What is left of the given time after the kill. */
    Duration timeUntil(Duration afterTheKill) {
        return Duration.between(Instant.now(), killed.plus(afterTheKill));
    }

    /** Section 5.5: after a standstill, Kafka can shut out the consumers. The health check says DOWN in this time. */
    void tellShutOuts(ServiceProcess service) throws IOException {
        List<OffsetDateTime> away = findTimes(service, "Kafka has shut out a consumer");
        List<OffsetDateTime> back = findTimes(service, "consumers are back in the consumer group");
        round.tell(away.isEmpty() ? "Kafka has shut out no consumer"
                : "Kafka has shut out a consumer. The health check said DOWN from %s until %s".formatted(away, back));
    }

    private static List<OffsetDateTime> findTimes(ServiceProcess service, String text) throws IOException {
        return service.findLines(text).stream()
                .map(line -> OffsetDateTime.parse(line.substring(0, line.indexOf(' ')))).toList();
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

    /** No reply, or a 500. A request without a connection was not sent, so it was not under way. */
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
