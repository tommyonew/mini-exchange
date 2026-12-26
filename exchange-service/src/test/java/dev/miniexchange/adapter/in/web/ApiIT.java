package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.support.IntegrationTest;
import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.json.BasicJsonTester;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.MediaType;
import org.springframework.http.RequestEntity;
import org.springframework.http.ResponseEntity;

/** The whole service over real HTTP. */
class ApiIT extends IntegrationTest {

    private static final String DEPOSIT = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";
    private static final String ORDER = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY", "limitPrice": 9100,
              "quantity": 100 }""";

    private final BasicJsonTester json = new BasicJsonTester(ApiIT.class);

    @Autowired
    private TestRestTemplate http;

    @Test
    void should_place_and_find_an_order_over_http() {
        assertReply(post("/internal/api/v1/deposits", DEPOSIT), 201, DEPOSIT);

        ResponseEntity<String> placed = post("/api/v1/orders", ORDER);

        assertThat(jdbc.queryForList("SELECT id FROM orders", Long.class)).hasSize(1);
        long orderId = jdbc.queryForObject("SELECT id FROM orders", Long.class);
        String order = """
                { "orderId": %d, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                  "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
                  "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }""".formatted(orderId);
        assertReply(placed, 201, order);
        assertReply(get("/api/v1/orders/" + orderId), 200, order);
        assertReply(get("/api/v1/orders?accountId=7&clientOrderId=a-1"), 200, order);
        assertReply(get("/api/v1/accounts/7/balances"), 200, """
                [ { "asset": "IDR", "available": 90000, "held": 910000 } ]""");
    }

    /** The service reads JSON with the same rules as the tests of the controllers. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "'\"a-1\"'  | 5              | clientOrderId",
        "9100       | '\"9100\"'     | limitPrice",
        "9100       | 9100.7         | limitPrice",
        "'\"BUY\"'  | 0              | side",
        "'\"ALFA\"' | '\"\\u0000\"'   | symbol"})
    void should_refuse_an_order_and_store_nothing_when_a_value_is_wrong(String value, String wrong, String field) {
        assertReply(post("/internal/api/v1/deposits", DEPOSIT), 201, DEPOSIT);

        ResponseEntity<String> reply = post("/api/v1/orders", ORDER.replace(value, wrong));

        assertReply(reply, 400, """
                { "code": "VALIDATION_FAILED", "message": "Missing or not allowed: %s",
                  "timestamp": "2026-12-25T03:00:00.123456Z" }""".formatted(field));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders", Long.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox", Long.class)).isZero();
        assertThat(jdbc.queryForList("SELECT ref FROM ledger_txn", String.class)).containsExactly("DEPOSIT:d-1");
    }

    @Test
    void should_refuse_a_deposit_and_store_nothing_when_a_value_is_wrong() {
        ResponseEntity<String> reply = post("/internal/api/v1/deposits", DEPOSIT.replace("IDR", "IDR\\u0000"));

        assertReply(reply, 400, """
                { "code": "VALIDATION_FAILED", "message": "Missing or not allowed: asset",
                  "timestamp": "2026-12-25T03:00:00.123456Z" }""");
        assertThat(jdbc.queryForList("SELECT id FROM account", Long.class)).containsExactly(0L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM deposit", Long.class)).isZero();
    }

    /** The reply of a request that fits no endpoint comes from Spring. */
    @Test
    void should_keep_the_status_of_spring_when_no_endpoint_fits() {
        assertThat(get("/api/v1/nothing").getStatusCode().value()).isEqualTo(404);
        assertThat(http.exchange(RequestEntity.delete("/api/v1/orders/1").build(), String.class)
                .getStatusCode().value()).isEqualTo(405);
        assertThat(http.exchange(RequestEntity.post("/api/v1/orders").contentType(MediaType.TEXT_PLAIN).body(ORDER),
                String.class).getStatusCode().value()).isEqualTo(415);
    }

    @Test
    void should_store_nothing_when_client_does_not_accept_json() {
        assertReply(post("/internal/api/v1/deposits", DEPOSIT), 201, DEPOSIT);

        ResponseEntity<String> reply = http.exchange(RequestEntity.post("/api/v1/orders")
                .contentType(MediaType.APPLICATION_JSON).accept(MediaType.TEXT_PLAIN).body(ORDER), String.class);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders", Long.class)).isZero();
        assertThat(reply.getStatusCode().value()).isEqualTo(406);
    }

    /** Each form is the id of the order for a reader who is not strict. The last one is a plain number. */
    @Test
    void should_store_no_cancel_when_order_id_is_not_written_plainly() {
        assertReply(post("/internal/api/v1/deposits", DEPOSIT), 201, DEPOSIT);
        assertThat(post("/api/v1/orders", ORDER).getStatusCode().value()).isEqualTo(201);
        long id = jdbc.queryForObject("SELECT id FROM orders", Long.class);

        assertThat(List.of("0x" + Long.toHexString(id), "%23" + Long.toHexString(id), "%2B" + id, "+" + id, "0" + id,
                "%20" + id, id + "%20", id + "%09")).allSatisfy(form -> assertReply(cancel(form), 400, """
                { "code": "VALIDATION_FAILED", "message": "Missing or not allowed: orderId",
                  "timestamp": "2026-12-25T03:00:00.123456Z" }"""));

        assertThat(jdbc.queryForList("SELECT event_id FROM outbox", String.class)).containsExactly("PLACE:" + id);
        assertThat(cancel("" + id).getStatusCode().value()).isEqualTo(202);
    }

    /** The repeat tells the truth about the first request, and an error keeps its reply. */
    @ParameterizedTest
    @ValueSource(strings = {"ISO-8859-1", "UTF-16", "UTF-32", "windows-1252"})
    void should_answer_the_order_and_its_repeat_when_client_names_another_charset(String charset) {
        assertReply(post("/internal/api/v1/deposits", DEPOSIT), 201, DEPOSIT);
        RequestEntity<String> request = RequestEntity.post("/api/v1/orders").contentType(MediaType.APPLICATION_JSON)
                .header("Accept", "application/json;charset=" + charset).body(ORDER);

        ResponseEntity<String> placed = http.exchange(request, String.class);
        ResponseEntity<String> repeated = http.exchange(request, String.class);
        ResponseEntity<String> unknown = http.exchange(RequestEntity.get("/api/v1/orders/0")
                .header("Accept", "application/json;charset=" + charset).build(), String.class);

        String order = """
                { "orderId": %d, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                  "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
                  "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }"""
                .formatted(jdbc.queryForObject("SELECT id FROM orders", Long.class));
        assertReply(placed, 201, order);
        assertReply(repeated, 200, order);
        assertReply(unknown, 404, """
                { "code": "ORDER_NOT_FOUND", "message": "Order 0 does not exist",
                  "timestamp": "2026-12-25T03:00:00.123456Z" }""");
    }

    private ResponseEntity<String> cancel(String rawOrderId) {
        return http.exchange(RequestEntity.post(URI.create("/api/v1/orders/" + rawOrderId + "/cancel")).build(),
                String.class);
    }

    private ResponseEntity<String> get(String path) {
        return http.getForEntity(path, String.class);
    }

    private ResponseEntity<String> post(String path, String body) {
        return http.exchange(RequestEntity.post(path).contentType(MediaType.APPLICATION_JSON).body(body),
                String.class);
    }

    private void assertReply(ResponseEntity<String> reply, int status, String body) {
        assertThat(reply.getStatusCode().value()).isEqualTo(status);
        assertThat(json.from(reply.getBody())).isStrictlyEqualToJson(body);
    }
}
