package dev.miniexchange.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.json.JsonTest;
import org.springframework.boot.test.json.JacksonTester;

/** The replies of section 5.1, with the settings of application.yaml. */
@JsonTest
class ResponseJsonTest {

    private static final Instant TIME = Instant.parse("2026-12-25T03:00:00.123456Z");

    @Autowired
    private JacksonTester<Object> json;

    @Test
    void should_write_the_order_of_the_spec() throws IOException {
        assertThat(json.write(new OrderResponse(123, 7, "a-1", "ALFA", OrderSide.BUY, 9_100, 100, 0, "ACCEPTED",
                TIME, null))).isStrictlyEqualToJson("""
                { "orderId": 123, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                  "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
                  "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }""");
    }

    @Test
    void should_write_the_deposit_of_the_spec() throws IOException {
        assertThat(json.write(new DepositResponse("d-1", 7, "IDR", 1_000_000))).isStrictlyEqualToJson("""
                { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""");
    }

    @Test
    void should_write_the_balance_of_the_spec() throws IOException {
        assertThat(json.write(new BalanceResponse("IDR", 90_000, 910_000))).isStrictlyEqualToJson("""
                { "asset": "IDR", "available": 90000, "held": 910000 }""");
    }

    @Test
    void should_write_the_error_of_the_spec() throws IOException {
        assertThat(json.write(new ErrorResponse("INSUFFICIENT_FUNDS", "Not enough available cash or shares", TIME)))
                .isStrictlyEqualToJson("""
                { "code": "INSUFFICIENT_FUNDS", "message": "Not enough available cash or shares",
                  "timestamp": "2026-12-25T03:00:00.123456Z" }""");
    }
}
