package dev.miniexchange.proof.drill;

import static dev.miniexchange.proof.drill.FakeService.answer;
import static dev.miniexchange.proof.drill.FakeService.cutReply;
import static dev.miniexchange.proof.drill.FakeService.halfReply;
import static dev.miniexchange.proof.drill.FakeService.noReply;
import static dev.miniexchange.proof.drill.FakeService.redirect;
import static dev.miniexchange.proof.drill.FakeService.silence;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpHandler;
import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** One request at a time. TrafficClientThreadsTest has the traffic of many clients. */
@Timeout(60)
class TrafficClientTest {

    private static final Place PLACE =
            new Place(new PlaceOrderRequest(7L, "a-1", "ALFA", OrderSide.BUY, 9100L, 100L));
    private static final String PLACE_REQUEST = """
            POST /api/v1/orders {"accountId":7,"clientOrderId":"a-1","symbol":"ALFA","side":"BUY",\
            "limitPrice":9100,"quantity":100}""";

    private static final String ORDER = """
            { "orderId": 123, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
              "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
              "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }""";
    private static final Reply STORED = new Stored(new OrderResponse(123, 7, "a-1", "ALFA", OrderSide.BUY, 9100, 100,
            0, "ACCEPTED", Instant.parse("2026-12-25T03:00:00.123456Z"), null));

    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(300);
    private static final Duration NO_PAUSE = Duration.ZERO;

    private final ClientJournal journal = new ClientJournal();
    private final List<FakeService> services = new ArrayList<>();

    @AfterEach
    void closeServices() {
        services.forEach(FakeService::close);
    }

    @Test
    void should_write_request_before_sending_it() throws Exception {
        List<Exchange> writtenBefore = new ArrayList<>();
        FakeService service = start(exchange -> {
            writtenBefore.addAll(journal.exchanges());
            answer(201, ORDER).handle(exchange);
        });

        client(service, LONG).send(PLACE);

        assertThat(writtenBefore).containsExactly(new Exchange(PLACE, Optional.empty()));
        assertThat(journal.exchanges()).containsExactly(new Exchange(PLACE, Optional.of(STORED)));
    }

    @Test
    void should_send_same_id_again_when_reply_is_missing() throws Exception {
        FakeService service = start(noReply(), noReply(), answer(200, ORDER));

        Reply reply = client(service, LONG).send(PLACE);

        assertThat(reply).isEqualTo(STORED);
        assertThat(service.requests).containsExactly(PLACE_REQUEST, PLACE_REQUEST, PLACE_REQUEST);
        assertThat(meanings()).containsExactly(Unknown.class, Unknown.class, Stored.class);
    }

    static Stream<Arguments> unknownReplies() {
        String error = "{ \"code\": \"INTERNAL_ERROR\", \"message\": \"x\", \"timestamp\": \"2026-12-25T03:00:00Z\" }";
        return Stream.of(
                Arguments.of("500", answer(500, error)),
                Arguments.of("another 5xx", answer(502, error)),
                Arguments.of("a redirect to a GET", redirect(302)),
                Arguments.of("a redirect of the POST", redirect(307)),
                Arguments.of("201 cut in the middle", cutReply(201, ORDER)),
                Arguments.of("422 cut in the middle", cutReply(422, error)),
                Arguments.of("201 without a body", answer(201, "")),
                Arguments.of("201 with half an order", answer(201, ORDER.substring(0, 90))),
                Arguments.of("201 without an order id", answer(201, ORDER.replace("orderId", "id"))),
                Arguments.of("201 with the order id null", answer(201, ORDER.replace("Id\": 123", "Id\": null"))),
                Arguments.of("201 with text after the order", answer(201, ORDER + " }")),
                Arguments.of("201 with nothing", answer(201, "null")),
                Arguments.of("404 that is not from the exchange", answer(404, "<html>Not Found</html>")),
                Arguments.of("404 from Spring", answer(404, "{ \"status\": 404, \"error\": \"Not Found\" }")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unknownReplies")
    void should_send_same_request_again_when_nobody_can_tell_what_is_stored(String name, HttpHandler reply)
            throws Exception {
        FakeService service = start(reply, answer(200, ORDER));

        assertThat(client(service, LONG).send(PLACE)).isEqualTo(STORED);

        assertThat(service.requests).containsExactly(PLACE_REQUEST, PLACE_REQUEST);
        assertThat(meanings()).containsExactly(Unknown.class, Stored.class);
    }

    /** The limit of the JDK client ends with the headers. Without our own limit, half a reply would hang for ever. */
    static Stream<HttpHandler> repliesThatNeverEnd() {
        return Stream.of(silence(), halfReply(201, ORDER));
    }

    /**
     * A client has one limit for all replies, so the good reply can also come too late when the machine stands still.
     * Then the client asks once more. So the number of requests is open here, but each one is in the journal, and the
     * client stops at the first good reply.
     */
    @ParameterizedTest
    @MethodSource("repliesThatNeverEnd")
    void should_give_up_and_send_again_when_the_reply_takes_too_long(HttpHandler reply) throws Exception {
        FakeService service = start(reply, answer(200, ORDER));

        assertThat(client(service, SHORT).send(PLACE)).isEqualTo(STORED);

        List<Class<?>> meanings = meanings();
        assertThat(service.requests).hasSizeBetween(2, meanings.size()).containsOnly(PLACE_REQUEST);
        assertThat(meanings.subList(0, meanings.size() - 1)).containsOnly(Unknown.class);
        assertThat(meanings).endsWith(Stored.class);
    }

    /** These replies say that nothing is stored. So the client goes on. Section 5.2 means every 4xx. */
    @ParameterizedTest
    @CsvSource({"400, VALIDATION_FAILED", "404, ACCOUNT_NOT_FOUND", "409, CLIENT_ORDER_ID_REUSED",
        "422, INSUFFICIENT_FUNDS", "499, SOMETHING_NEW", "503, BACKLOG_FULL"})
    void should_not_send_again_when_the_request_was_refused(int status, String code) throws Exception {
        FakeService service = start(answer(status, """
                { "code": "%s", "message": "x", "timestamp": "2026-12-25T03:00:00.123456Z" }""".formatted(code)));

        assertThat(client(service, LONG).send(PLACE)).isEqualTo(new Refused(status, code));

        assertThat(service.requests).containsExactly(PLACE_REQUEST);
        assertThat(meanings()).containsExactly(Refused.class);
    }

    @Test
    void should_send_a_cancel_to_the_order_id() throws Exception {
        FakeService service = start(noReply(), answer(202, ORDER));

        assertThat(client(service, LONG).send(new Cancel(PLACE.order(), 123))).isEqualTo(STORED);

        assertThat(service.requests)
                .containsExactly("POST /api/v1/orders/123/cancel", "POST /api/v1/orders/123/cancel");
        assertThat(meanings()).containsExactly(Unknown.class, Stored.class);
    }

    /**
     * The JDK client can repeat a request by itself when an open connection breaks. Then the journal would show one
     * reply and hide a missing one. The connection stays open after each good reply, so the next request uses it.
     */
    @Test
    void should_write_every_request_that_reaches_the_service() throws Exception {
        FakeService service = start(answer(201, ORDER), noReply(), answer(200, ORDER), noReply(), answer(200, ORDER));
        TrafficClient client = client(service, LONG);

        client.send(PLACE);
        client.send(PLACE);
        client.send(PLACE);

        assertThat(service.requests).hasSize(5);
        assertThat(meanings()).containsExactly(
                Stored.class, Unknown.class, Stored.class, Unknown.class, Stored.class);
    }

    /** With HTTP/2 the JDK client repeats a request by itself when the service says that it did not process it. */
    @Test
    void should_not_offer_http_2() throws Exception {
        List<String> headers = new ArrayList<>();
        FakeService service = start(exchange -> {
            headers.addAll(exchange.getRequestHeaders().keySet());
            answer(201, ORDER).handle(exchange);
        });

        client(service, LONG).send(PLACE);

        assertThat(headers).contains("Content-type").doesNotContain("Upgrade", "Http2-settings");
    }

    /** Drill P4 moves the traffic while requests wait for the first service. */
    @Test
    void should_send_same_id_to_the_second_service_when_the_address_changes() throws Exception {
        FakeService first = start(noReply());
        FakeService second = start(answer(201, ORDER));
        Iterator<URI> addresses = List.of(first.address(), second.address()).iterator();

        assertThat(client(addresses::next, LONG).send(PLACE)).isEqualTo(STORED);

        assertThat(first.requests).containsExactly(PLACE_REQUEST);
        assertThat(second.requests).containsExactly(PLACE_REQUEST);
    }

    private FakeService start(HttpHandler... answers) throws IOException {
        FakeService service = new FakeService(answers);
        services.add(service);
        return service;
    }

    private TrafficClient client(FakeService service, Duration timeLimit) {
        return client(service::address, timeLimit);
    }

    private TrafficClient client(Supplier<URI> address, Duration timeLimit) {
        return new TrafficClient(address, journal, timeLimit, NO_PAUSE);
    }

    private List<Class<?>> meanings() {
        assertThat(journal.exchanges()).extracting(Exchange::request).containsOnly((Request) journal.exchanges()
                .get(0).request());
        return journal.exchanges().stream().<Class<?>>map(exchange -> exchange.reply().orElseThrow().getClass())
                .toList();
    }
}
