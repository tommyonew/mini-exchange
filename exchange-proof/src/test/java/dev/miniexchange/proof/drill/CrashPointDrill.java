package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** The service dies at a crash point of section 6.3, in the middle of the traffic. */
@Timeout(300)
class CrashPointDrill {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    private static Infrastructure infrastructure;
    private static JdbcTemplate jdbc;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        infrastructure = new Infrastructure();
        jdbc = new JdbcTemplate(infrastructure.database());
    }

    @AfterAll
    static void stopInfrastructure() throws Exception {
        infrastructure.close();
    }

    /** One round for each point, or ten with -Ddrill.mode=full. The seeds are the numbers of the rounds. */
    static LongStream seeds() {
        return LongStream.rangeClosed(1, "full".equals(System.getProperty("drill.mode")) ? 10 : 1);
    }

    /**
     * Without the proofs, a crash inside of TX-1 would look the same: nothing is stored, and the repeat of the client
     * stores the order. The eight clients have at most seven other orders under way when the process dies.
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_service_dies_at_K2(long seed) throws Exception {
        int calls = 400 + new Random(seed).nextInt(400);
        DrillRound round = new DrillRound("K2", seed, infrastructure);
        try (round) {
            ServiceProcess first = round.startService("--drill.crash.point=K2", "--drill.crash.calls=" + calls);
            round.startTraffic();
            String request = first.awaitCrash(Point.K2, LIMIT);

            long orders = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
            round.prove(orders >= calls && orders <= calls + 7,
                    "crash at K2 after " + calls + " new orders, stored are " + orders);
            List<String> stored = findWithHoldAndCommand(request);
            round.prove(stored.size() == 1,
                    "the request with " + request + " died. Before the restart, its hold, its command and: " + stored);

            round.startService();
            await("a reply for " + request).atMost(LIMIT)
                    .until(() -> replies(round, request).stream().anyMatch(reply -> reply.startsWith("order")));
            round.continueTraffic();
            round.prove(replies(round, request).equals(Stream.concat(Stream.of("Unknown"), stored.stream()).toList()),
                    "its client was told: " + replies(round, request));

            assertThat(round.findProblems()).isEmpty();
        }
        assertThat(round.folder().resolve("report.txt")).content().startsWith("GREEN").contains("exit code 137");
    }

    private static List<String> findWithHoldAndCommand(String request) {
        return jdbc.queryForList("""
                SELECT 'order ' || o.id
                FROM orders o
                JOIN ledger_txn h ON h.ref = 'HOLD:' || o.id
                JOIN outbox x ON x.event_id = 'PLACE:' || o.id
                WHERE 'client order id ' || o.client_order_id || ' of account ' || o.account_id = ?
                """, String.class, request);
    }

    /**
     * The different replies for this order, in the order in which they came first. No reply at all is "Unknown". A 422
     * is not final, so the request that died can be the repeat of an order that was refused before. That is left out.
     */
    private static List<String> replies(DrillRound round, String request) {
        return round.journal().exchanges().stream()
                .filter(exchange -> exchange.request() instanceof Place place && request.equals(nameOf(place.order())))
                .flatMap(exchange -> exchange.reply().stream()).dropWhile(Refused.class::isInstance)
                .map(reply -> reply instanceof Stored stored ? "order " + stored.order().orderId()
                        : reply.getClass().getSimpleName()).distinct().toList();
    }

    private static String nameOf(PlaceOrderRequest order) {
        return "client order id " + order.clientOrderId() + " of account " + order.accountId();
    }
}
