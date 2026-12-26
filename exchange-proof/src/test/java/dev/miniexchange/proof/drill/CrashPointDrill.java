package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.api.DepositRequest;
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
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The service dies at a crash point of section 6.3, in the middle of the traffic. */
@Timeout(300)
class CrashPointDrill extends DrillSetup {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    /**
     * At K1, nobody knows yet whether the account can pay. If it cannot, the repeat after the restart is refused, and
     * the round proves nothing. With this money, no order is refused.
     */
    private static final List<DepositRequest> MUCH_MORE = OrderGenerator.deposits().stream()
            .map(usual -> new DepositRequest("more-" + usual.depositId(), usual.accountId(), usual.asset(),
                    1_000_000_000_000L)).toList();

    private static final PlaceOrderRequest ORDER =
            new PlaceOrderRequest(3L, "s1-c2-100", "ALFA", OrderSide.BUY, 9100L, 100L);
    private static final Refused REFUSED = new Refused(422, "INSUFFICIENT_FUNDS");
    private static final Stored STORED = new Stored(new OrderResponse(950, 3, "s1-c2-100", "ALFA", OrderSide.BUY, 9100,
            100, 0, "ACCEPTED", Instant.parse("2026-12-25T03:00:00Z"), null));

    /** One round for each point, or ten with -Ddrill.mode=full. The seeds are the numbers of the rounds. */
    static Stream<Arguments> rounds() {
        return LongStream.rangeClosed(1, "full".equals(System.getProperty("drill.mode")) ? 10 : 1).boxed()
                .flatMap(seed -> Stream.of(Point.values()).map(point -> Arguments.of(point, seed)));
    }

    /**
     * The traffic has run for 1.5 to 3.5 seconds then. One second normally has 270 new orders and 35 runs of the relay.
     * The engine settles 150 batches in it, and 50 of them have a trade. After a restart it builds four books.
     */
    private static int callsUntilTheCrash(Point point, Random random) {
        return switch (point) {
            case K1, K2 -> 600 + random.nextInt(400);
            case K3 -> 50 + random.nextInt(50);
            case K4 -> 75 + random.nextInt(75);
            case K5, K6 -> 250 + random.nextInt(250);
            case K7 -> 1 + random.nextInt(4);
        };
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("rounds")
    void should_lose_nothing_when_service_dies_at_the_point(Point point, long seed) throws Exception {
        int calls = callsUntilTheCrash(point, new Random(seed));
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

    /** Steps 2 to 4. For K7, a first service must leave live orders behind, and the clients go on. */
    private static String runUntilTheCrash(DrillRound round, Point point, int calls) throws Exception {
        if (point == Point.K7) {
            ServiceProcess first = round.startService();
            round.startTraffic();
            round.awaitEnoughTraffic();
            first.close();
        }
        ServiceProcess dying = round.startService("--drill.crash.point=" + point, "--drill.crash.calls=" + calls);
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
