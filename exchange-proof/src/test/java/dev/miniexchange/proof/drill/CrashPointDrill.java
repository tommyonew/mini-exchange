package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The service dies at a crash point of section 6.3, in the middle of the traffic. */
@Timeout(300)
class CrashPointDrill extends DrillSetup {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    private static final PlaceOrderRequest ORDER =
            new PlaceOrderRequest(3L, "s1-c2-100", "ALFA", OrderSide.BUY, 9100L, 100L);
    private static final Refused REFUSED = new Refused(422, "INSUFFICIENT_FUNDS");
    private static final Stored STORED = new Stored(new OrderResponse(950, 3, "s1-c2-100", "ALFA", OrderSide.BUY, 9100,
            100, 0, "ACCEPTED", Instant.parse("2026-12-25T03:00:00Z"), null));

    /** One round for each point, or ten with -Ddrill.mode=full. The seeds are the numbers of the rounds. */
    static LongStream seeds() {
        return LongStream.rangeClosed(1, "full".equals(System.getProperty("drill.mode")) ? 10 : 1);
    }

    /**
     * Without the proofs, a crash inside of TX-1 would look the same: nothing is stored, and the repeat of the client
     * stores the order. For the number of orders, the lower limit is the proof: each call that was counted has stored
     * its order. The other clients go on until the process is really dead, and with a slow disk that takes time. So the
     * upper limit is wide. It only shows that the crash came near its call.
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_service_dies_at_K2(long seed) throws Exception {
        int calls = 600 + new Random(seed).nextInt(400);
        DrillRound played = play("K2", seed, round -> {
            ServiceProcess first = round.startService("--drill.crash.point=K2", "--drill.crash.calls=" + calls);
            round.startTraffic();
            String request = first.awaitCrash(Point.K2, LIMIT);

            long orders = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
            round.prove(orders >= calls && orders < 2 * calls,
                    "crash at K2 after " + calls + " new orders, stored are " + orders);
            List<String> stored = findWithHoldAndCommand(request);
            round.prove(stored.size() == 1,
                    "died: " + request + ". Stored with hold and command before the restart: " + stored);

            round.startService();
            await("a reply for " + request).atMost(LIMIT).until(() -> replies(round.journal(), request).stream()
                    .anyMatch(reply -> reply.startsWith("order")));
            round.continueTraffic();
            List<String> told = replies(round.journal(), request);
            round.prove(told.equals(Stream.concat(Stream.of("Unknown"), stored.stream()).toList()),
                    "its client was told: " + told);
        });

        assertThat(played.problems()).isEmpty();
        assertThat(played.folder().resolve("report.txt")).content().startsWith("GREEN").contains("exit code 137");
    }

    /** The first request got no connection to PostgreSQL. The second one was refused. The third one died at K2. */
    @Test
    void should_leave_out_older_replies_when_the_order_was_refused_before() {
        assertThat(repliesAfter(new Unknown("Status 500"), REFUSED, new Unknown("No reply"), STORED))
                .containsExactly("Unknown", "order 950");
    }

    /** Then the request that was refused is the last one before the order. The older reply must not count for it. */
    @Test
    void should_leave_out_older_replies_when_the_order_was_stored_right_after_the_refusal() {
        assertThat(repliesAfter(new Unknown("No reply"), REFUSED, STORED)).containsExactly("order 950");
    }

    @Test
    void should_leave_out_all_replies_before_the_last_refusal_when_the_order_was_refused_twice() {
        assertThat(repliesAfter(REFUSED, new Unknown("No reply"), REFUSED, STORED)).containsExactly("order 950");
    }

    private static List<String> repliesAfter(Reply... history) {
        ClientJournal journal = new ClientJournal();
        Stream.of(history).forEach(reply -> journal.write(journal.write(new Place(ORDER)), reply));
        return replies(journal, "client order id s1-c2-100 of account 3");
    }

    private List<String> findWithHoldAndCommand(String request) {
        return jdbc.queryForList("""
                SELECT 'order ' || o.id
                FROM orders o
                JOIN ledger_txn h ON h.ref = 'HOLD:' || o.id
                JOIN outbox x ON x.event_id = 'PLACE:' || o.id
                WHERE 'client order id ' || o.client_order_id || ' of account ' || o.account_id = ?
                """, String.class, request);
    }

    /**
     * The different replies for this order since its last refusal, in the order in which they came first. No reply at
     * all is "Unknown". A 422 is not final, so the request that died can be the repeat of an order that was refused
     * before.
     */
    private static List<String> replies(ClientJournal journal, String request) {
        List<String> all = journal.exchanges().stream()
                .filter(exchange -> exchange.request() instanceof Place place && request.equals(nameOf(place.order())))
                .flatMap(exchange -> exchange.reply().stream())
                .map(reply -> reply instanceof Stored stored ? "order " + stored.order().orderId()
                        : reply.getClass().getSimpleName()).toList();
        return all.subList(all.lastIndexOf("Refused") + 1, all.size()).stream().distinct().toList();
    }

    private static String nameOf(PlaceOrderRequest order) {
        return "client order id " + order.clientOrderId() + " of account " + order.accountId();
    }
}
