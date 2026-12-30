package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * What a web page in a browser on this computer could send, over real HTTP. The tests write to a socket, because the
 * HTTP clients of Java do not let anybody choose Host and Origin.
 */
class ForeignRequestIT extends IntegrationTest {

    private static final String DEPOSIT = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";
    private static final String ORDER = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY", "limitPrice": 9100,
              "quantity": 100 }""";
    private static final String JSON = "Content-Type: application/json";
    private static final String WRONG_HOST = "The host name of the request is not 127.0.0.1 or localhost";
    private static final String OTHER_PAGE = "The request comes from another web page";
    private static final String OTHER_SITE = "The request comes from another web site";

    @LocalServerPort
    private int port;

    @Autowired
    private ExchangeSteps steps;

    @Nested
    class Host {

        /** The page has a name of its own that leads to 127.0.0.1. For the browser it is then the same origin. */
        @Test
        void should_store_no_deposit_when_host_and_origin_have_the_same_foreign_name() throws IOException {
            List<String> stored = everything();

            Reply reply = send("POST /internal/api/v1/deposits HTTP/1.1", DEPOSIT, JSON,
                    "Host: evil.example:" + port, "Origin: http://evil.example:" + port);

            assertRefused(reply, WRONG_HOST);
            assertThat(everything()).isEqualTo(stored);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM deposit", Long.class)).isZero();
        }

        @Test
        void should_store_no_order_when_host_is_foreign() throws IOException {
            steps.deposit(7, "IDR", 1_000_000);
            List<String> stored = everything();

            Reply reply = send("POST /api/v1/orders HTTP/1.1", ORDER, JSON, "Host: evil.example:" + port);

            assertRefused(reply, WRONG_HOST);
            assertThat(everything()).isEqualTo(stored);
        }

        @Test
        void should_store_no_cancel_when_host_is_foreign() throws IOException {
            long id = placeOrder();
            List<String> stored = everything();

            assertRefused(cancel(id, "Host: evil.example:" + port), WRONG_HOST);

            assertThat(everything()).isEqualTo(stored);
            assertThat(commands()).containsExactly("PLACE:" + id);
        }

        /** The first one shows a balance, the last three belong to no endpoint of the exchange. */
        @ParameterizedTest
        @ValueSource(strings = {"GET /api/v1/accounts/7/balances", "GET /actuator/health", "GET /actuator/metrics",
            "GET /v3/api-docs", "GET /nothing", "OPTIONS /api/v1/orders", "DELETE /api/v1/orders/1"})
        void should_refuse_every_path_and_method_when_host_is_foreign(String request) throws IOException {
            assertRefused(send(request + " HTTP/1.1", "", "Host: evil.example:" + port), WRONG_HOST);
        }

        /** Only HTTP/1.0 allows this. Tomcat then says that the server name is localhost. */
        @Test
        void should_refuse_when_there_is_no_host() throws IOException {
            assertRefused(send("GET /actuator/health HTTP/1.0", ""), WRONG_HOST);
        }

        /** The port is not the one of the service, as behind a tunnel. */
        @ParameterizedTest
        @ValueSource(strings = {"127.0.0.1:1", "127.0.0.1", "localhost:65535", "localhost"})
        void should_store_the_cancel_when_host_names_this_computer(String host) throws IOException {
            long id = placeOrder();

            assertThat(cancel(id, "Host: " + host).status()).isEqualTo(202);

            assertThat(commands()).containsExactly("PLACE:" + id, "CANCEL:" + id);
        }
    }

    @Nested
    class Origin {

        /** The last one is a page of another service on this computer. */
        @ParameterizedTest
        @ValueSource(strings = {"https://evil.example", "null", "http://127.0.0.1:1", "http://127.0.0.1.example.com",
            "http://localhost@example.com", "http://localhost:3000"})
        void should_store_no_cancel_when_origin_is_foreign(String origin) throws IOException {
            long id = placeOrder();
            List<String> stored = everything();

            assertRefused(cancel(id, "Host: 127.0.0.1:" + port, "Origin: " + origin), OTHER_PAGE);

            assertThat(everything()).isEqualTo(stored);
            assertThat(commands()).containsExactly("PLACE:" + id);
        }

        @Test
        void should_store_no_cancel_when_one_of_two_origins_is_foreign() throws IOException {
            long id = placeOrder();

            assertRefused(cancel(id, "Host: 127.0.0.1:" + port, "Origin: http://127.0.0.1:" + port,
                    "Origin: https://evil.example"), OTHER_PAGE);

            assertThat(commands()).containsExactly("PLACE:" + id);
        }

        /** A form of a web page can send this without a question to the service. */
        @Test
        void should_store_no_deposit_when_origin_is_foreign() throws IOException {
            List<String> stored = everything();

            assertRefused(send("POST /internal/api/v1/deposits HTTP/1.1", DEPOSIT, "Content-Type: text/plain",
                    "Host: localhost:" + port, "Origin: https://evil.example"), OTHER_PAGE);

            assertThat(everything()).isEqualTo(stored);
        }

        /** The browser asks this before it sends JSON. Without a yes, it does not send the order. */
        @Test
        void should_refuse_the_question_of_the_browser_when_origin_is_foreign() throws IOException {
            assertRefused(send("OPTIONS /api/v1/orders HTTP/1.1", "", "Host: 127.0.0.1:" + port,
                    "Origin: https://evil.example", "Access-Control-Request-Method: POST",
                    "Access-Control-Request-Headers: content-type"), OTHER_PAGE);
        }

        /** A browser leaves out the port 80 in both headers. */
        @ParameterizedTest
        @ValueSource(strings = {"127.0.0.1:%d", "localhost:%d", "localhost"})
        void should_store_the_cancel_when_origin_is_the_service_itself(String form) throws IOException {
            long id = placeOrder();
            String host = form.formatted(port);

            assertThat(cancel(id, "Host: " + host, "Origin: http://" + host).status()).isEqualTo(202);

            assertThat(commands()).containsExactly("PLACE:" + id, "CANCEL:" + id);
        }

        /** What the client of the drill and the load script send. Neither has an Origin or a body. */
        @ParameterizedTest
        @ValueSource(strings = {"Java-http-client/17.0.21.1", "Grafana k6/2.4.0"})
        void should_store_the_cancel_when_client_is_no_browser(String client) throws IOException {
            long id = placeOrder();

            assertThat(cancel(id, "Host: 127.0.0.1:" + port, "User-Agent: " + client, JSON).status()).isEqualTo(202);

            assertThat(commands()).containsExactly("PLACE:" + id, "CANCEL:" + id);
        }
    }

    @Nested
    class SecFetchSite {

        @Test
        void should_store_no_cancel_when_site_is_foreign() throws IOException {
            long id = placeOrder();
            List<String> stored = everything();

            assertRefused(cancel(id, "Host: 127.0.0.1:" + port, "Sec-Fetch-Site: cross-site"), OTHER_SITE);

            assertThat(everything()).isEqualTo(stored);
            assertThat(commands()).containsExactly("PLACE:" + id);
        }

        /** Without the filter this gives 202, and the engine cancels the order. */
        @Test
        void should_store_no_cancel_when_a_foreign_page_sends_a_form() throws IOException {
            long id = placeOrder();
            List<String> stored = everything();

            Reply reply = cancel(id, "Host: 127.0.0.1:" + port, "Origin: https://evil.example",
                    "Sec-Fetch-Site: cross-site", "Content-Type: text/plain");

            assertRefused(reply, OTHER_PAGE);
            assertThat(everything()).isEqualTo(stored);
        }

        /** The user types the address of the description of the API. */
        @ParameterizedTest
        @ValueSource(strings = {"/v3/api-docs", "/v3/api-docs.yaml", "/actuator/health"})
        void should_show_the_page_when_user_opens_it_in_a_browser(String path) throws IOException {
            Reply reply = send("GET " + path + " HTTP/1.1", "", "Host: localhost:" + port, "Sec-Fetch-Site: none",
                    "Sec-Fetch-Mode: navigate", "Accept: text/html,application/xhtml+xml,*/*;q=0.8");

            assertThat(reply.status()).isEqualTo(200);
        }
    }

    private long placeOrder() {
        steps.deposit(7, "IDR", 1_000_000);
        return steps.placeOrder("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100)).order().orderId();
    }

    private Reply cancel(long orderId, String... headers) throws IOException {
        return send("POST /api/v1/orders/" + orderId + "/cancel HTTP/1.1", "", headers);
    }

    private Reply send(String requestLine, String body, String... headers) throws IOException {
        String head = Stream.of(Stream.of(requestLine), Stream.of(headers),
                        Stream.of("Connection: close", "Content-Length: " + body.length(), "", ""))
                .flatMap(lines -> lines).reduce((one, next) -> one + "\r\n" + next).orElseThrow();
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10_000);
            socket.getOutputStream().write((head + body).getBytes(StandardCharsets.UTF_8));
            return Reply.of(new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private static void assertRefused(Reply reply, String message) {
        assertThat(reply.status()).as("status of %s", reply).isEqualTo(403);
        assertThat(reply.headers()).contains("Content-Type: application/json")
                .noneMatch(line -> line.startsWith("Access-Control-"));
        assertThat(reply.body()).isEqualTo("{\"code\":\"REQUEST_NOT_ALLOWED\",\"message\":\"" + message
                + "\",\"timestamp\":\"2026-12-25T03:00:00.123456Z\"}");
    }

    private List<String> commands() {
        return jdbc.queryForList("SELECT event_id FROM outbox ORDER BY id", String.class);
    }

    private List<String> everything() {
        return Stream.of("account", "deposit", "orders", "outbox", "ledger_txn", "ledger_entry", "balance")
                .flatMap(table -> jdbc.queryForList(
                        "SELECT '" + table + "' || t::text FROM " + table + " t ORDER BY 1", String.class).stream())
                .toList();
    }

    private record Reply(int status, List<String> headers, String body) {

        static Reply of(String text) {
            String[] parts = text.split("\r\n\r\n", 2);
            List<String> lines = parts[0].lines().toList();
            return new Reply(Integer.parseInt(lines.get(0).split(" ")[1]), lines, parts[1]);
        }
    }
}
