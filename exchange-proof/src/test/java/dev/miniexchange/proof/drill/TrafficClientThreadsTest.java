package dev.miniexchange.proof.drill;

import static dev.miniexchange.proof.drill.FakeService.answer;
import static dev.miniexchange.proof.drill.FakeService.silence;
import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpHandler;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Eight clients at the same time. TrafficClientTest has the details of one request. */
@Timeout(60)
class TrafficClientThreadsTest {

    private static final int CLIENTS = 8;
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final Duration AN_HOUR = Duration.ofHours(1);

    private final ClientJournal journal = new ClientJournal();
    private final AtomicLong lastOrderId = new AtomicLong();

    /**
     * The address is asked before each request. So it can hold all clients back until the last one is there. The test
     * stops at the first round that fails, because each one can wait for half a minute.
     */
    @RepeatedTest(value = 50, failureThreshold = 1)
    void should_send_with_every_client_until_it_is_closed() throws Exception {
        CyclicBarrier start = new CyclicBarrier(CLIENTS);
        ThreadLocal<Boolean> started = ThreadLocal.withInitial(() -> false);
        try (FakeService service = new FakeService(orders())) {
            TrafficClient traffic = new TrafficClient(() -> {
                if (!started.get()) {
                    started.set(true);
                    waitFor(start);
                }
                return service.address();
            }, journal, LONG, AN_HOUR);
            traffic.start(clients());
            waitForRequests(200);
            traffic.close();

            List<Exchange> exchanges = journal.exchanges();
            assertThat(exchanges).allSatisfy(exchange -> assertThat(exchange.reply()).isPresent());
            assertThat(service.requests).hasSize(exchanges.size());
            assertThat(exchanges.stream().map(exchange -> exchange.request().order().clientOrderId().split("-")[1])
                    .collect(toSet())).containsExactlyInAnyOrder("c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7");
            assertNothingChangesFor(Duration.ofMillis(20));
        }
    }

    /** Every third order is refused, so it has no id to cancel. */
    @Test
    void should_cancel_only_confirmed_orders_and_with_the_id_from_the_reply() throws Exception {
        try (FakeService service = new FakeService(orders())) {
            TrafficClient traffic = new TrafficClient(service::address, journal, LONG, AN_HOUR);
            traffic.start(clients());
            waitForRequests(1_000);
            traffic.close();
        }

        Map<PlaceOrderRequest, Long> orderIds = new HashMap<>();
        int cancels = 0;
        for (Exchange exchange : journal.exchanges()) {
            if (exchange.request() instanceof Cancel cancel) {
                assertThat(orderIds).containsEntry(cancel.order(), cancel.orderId());
                cancels++;
            } else if (exchange.reply().orElseThrow() instanceof Stored stored) {
                orderIds.put(exchange.request().order(), stored.order().orderId());
            }
        }
        assertThat(cancels).isGreaterThan(20);
    }

    /** The pause is an hour. So a second try means a client that does not wait, and a slow close would never end. */
    @Test
    void should_wait_before_the_next_try_when_the_service_is_down() throws Exception {
        FakeService service = new FakeService(orders());
        URI nobody = service.address();
        service.close();
        TrafficClient traffic = new TrafficClient(() -> nobody, journal, LONG, AN_HOUR);

        traffic.start(clients());
        waitForReplies();
        assertNothingChangesFor(Duration.ofMillis(300));
        traffic.close();

        assertThat(journal.exchanges()).hasSize(8).allSatisfy(exchange ->
                assertThat(exchange.reply().orElseThrow()).isInstanceOf(Unknown.class));
    }

    /** A paused service takes the connection and never answers. */
    @Test
    void should_end_after_the_time_limit_when_the_service_is_silent() throws Exception {
        try (FakeService service = new FakeService(silence())) {
            TrafficClient traffic = new TrafficClient(service::address, journal, Duration.ofMillis(500), AN_HOUR);
            traffic.start(clients());
            waitForRequests(CLIENTS);
            traffic.close();
        }

        assertThat(journal.exchanges()).hasSize(8).allSatisfy(exchange ->
                assertThat(exchange.reply().orElseThrow()).isInstanceOf(Unknown.class));
    }

    /** A client that fails sends nothing more. Without this error, a drill could be green without any traffic. */
    @Test
    void should_throw_the_error_of_a_client_when_it_is_closed() {
        Supplier<URI> broken = () -> {
            throw new IllegalStateException("no address");
        };
        TrafficClient traffic = new TrafficClient(broken, journal, LONG, AN_HOUR);
        traffic.start(clients());

        assertThatThrownBy(traffic::close).isInstanceOf(ExecutionException.class).hasMessageContaining("no address");
        waitForReplies();
    }

    private void waitForRequests(int number) {
        await().atMost(LONG).untilAsserted(() -> assertThat(journal.exchanges()).hasSizeGreaterThanOrEqualTo(number));
    }

    /** Every client has got the reply to its first request. */
    private void waitForReplies() {
        await().atMost(LONG).untilAsserted(() -> assertThat(journal.exchanges().stream()
                .filter(exchange -> exchange.reply().isPresent())).hasSizeGreaterThanOrEqualTo(CLIENTS));
    }

    private void assertNothingChangesFor(Duration time) {
        List<Exchange> now = journal.exchanges();
        await().pollInterval(Duration.ofMillis(5)).during(time).atMost(LONG)
                .until(() -> journal.exchanges().equals(now));
    }

    /** Every reply has a new order id. Only the id matters to the client. */
    private HttpHandler orders() {
        return exchange -> {
            long orderId = lastOrderId.incrementAndGet();
            boolean cancel = exchange.getRequestURI().getPath().endsWith("/cancel");
            if (!cancel && orderId % 3 == 0) {
                answer(422, """
                        { "code": "INSUFFICIENT_FUNDS", "message": "x", "timestamp": "2026-12-25T03:00:00Z" }""")
                        .handle(exchange);
                return;
            }
            answer(cancel ? 202 : 201, """
                    { "orderId": %d, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                      "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
                      "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }""".formatted(orderId))
                    .handle(exchange);
        };
    }

    private static List<OrderGenerator> clients() {
        return IntStream.range(0, CLIENTS).mapToObj(client -> new OrderGenerator(1, client)).toList();
    }

    private static void waitFor(CyclicBarrier start) {
        try {
            start.await(60, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
