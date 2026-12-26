package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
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
