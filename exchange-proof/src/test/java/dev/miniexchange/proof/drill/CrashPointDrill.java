package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The service dies at a crash point of section 6.3, in the middle of the traffic. */
@Timeout(300)
class CrashPointDrill extends DrillSetup {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    /** The golden ratio minus 1. The fractions of its multiples spread evenly from 0 to 1, for any number of rounds. */
    private static final double STEP = 0.618034;

    private static final PlaceOrderRequest ORDER =
            new PlaceOrderRequest(3L, "s1-c2-100", "ALFA", OrderSide.BUY, 9100L, 100L);
    private static final Refused REFUSED = new Refused(422, "INSUFFICIENT_FUNDS");
    private static final Stored STORED = new Stored(new OrderResponse(950, 3, "s1-c2-100", "ALFA", OrderSide.BUY, 9100,
            100, 0, "ACCEPTED", Instant.parse("2026-12-25T03:00:00Z"), null));

    /** One round for each point, or ten in the full mode. */
    static Stream<Arguments> rounds() {
        return DrillMode.seeds(1, 10).flatMap(seed ->
                Stream.of(Point.values()).map(point -> Arguments.of(point, seed)));
    }

    /**
     * The traffic has run for 1 to 6 seconds then. One second normally has 270 new orders and 30 runs of the relay.
     * With the slow relay of K4 to K6, the engine settles about 23 batches in it, and 21 of them have a trade. After a
     * restart it builds four books.
     *
     * <p>The rounds of a point must die far apart. The random numbers of neighbouring seeds often lie close together.
     */
    static int callsUntilTheCrash(Point point, long seed) {
        double share = seed * STEP % 1;
        return switch (point) {
            case K1, K2 -> 600 + (int) (400 * share);
            case K3 -> 50 + (int) (50 * share);
            case K4 -> 15 + (int) (25 * share);
            case K5, K6 -> 25 + (int) (35 * share);
            case K7 -> 1 + (int) (4 * share);
        };
    }

    /** For the service that dies. With the normal tick of the relay, K4 to K6 would nearly never hit a full batch. */
    static List<String> settingsOf(Point point, int calls) {
        List<String> crash = List.of("--drill.crash.point=" + point, "--drill.crash.calls=" + calls);
        return switch (point) {
            case K4, K5, K6 -> Stream.concat(crash.stream(), Stream.of("--exchange.relay.tick=500ms")).toList();
            default -> crash;
        };
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("rounds")
    void should_lose_nothing_when_service_dies_at_the_point(Point point, long seed) throws Exception {
        int calls = callsUntilTheCrash(point, seed);
        DrillRound played = play(point.name(), seed, round -> {
            CrashProofs proofs = new CrashProofs(round, jdbc, point, runUntilTheCrash(round, point, calls));
            proofs.beforeTheRestart(calls);
            ServiceProcess next = round.startService();
            round.continueTraffic();
            proofs.afterTheRestart(next);
        });

        assertThat(played.problems()).isEmpty();
        assertThat(played.folder().resolve("report.txt")).content().startsWith("GREEN").contains("exit code 137");
    }

    /**
     * Steps 2 to 4. At K1, nobody knows yet whether the account can pay. If it cannot, the repeat after the restart is
     * refused, and the round proves nothing. For K7, a first service must leave live orders behind.
     */
    private static String runUntilTheCrash(DrillRound round, Point point, int calls) throws Exception {
        if (point == Point.K7) {
            ServiceProcess first = round.startService();
            round.startTraffic();
            round.awaitEnoughTraffic();
            first.close();
        }
        ServiceProcess dying = round.startService(settingsOf(point, calls).toArray(String[]::new));
        if (point == Point.K1) {
            round.deposit(MUCH_MORE);
        }
        if (point != Point.K7) {
            round.startTraffic();
        }
        return dying.awaitCrash(point, LIMIT);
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

    /**
     * The different replies for this order since its last refusal, in the order in which they came first. No reply at
     * all is "Unknown". A 422 is not final, so the request that died can be the repeat of an order that was refused
     * before.
     */
    static List<String> replies(ClientJournal journal, String request) {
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
