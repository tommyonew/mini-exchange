package dev.miniexchange.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.json.JsonTest;
import org.springframework.boot.test.json.JacksonTester;

@JsonTest
class OrderCommandEventTest {

    private static final Instant TIME = Instant.parse("2026-12-25T03:00:00.123456Z");

    @Autowired
    private JacksonTester<OrderCommandEvent> json;

    @Test
    void should_have_the_json_of_the_spec_when_order_is_placed() throws IOException {
        assertThat(json.write(new OrderCommandEvent("PLACE:123", "ORDER_PLACED", "exchange-intake", TIME, 1,
                123L, "ALFA", 7L, OrderSide.BUY, 9_100L, 100L))).isStrictlyEqualToJson("""
                { "eventId": "PLACE:123", "eventType": "ORDER_PLACED", "source": "exchange-intake",
                  "timestamp": "2026-12-25T03:00:00.123456Z", "version": 1, "orderId": 123, "symbol": "ALFA",
                  "accountId": 7, "side": "BUY", "limitPrice": 9100, "quantity": 100 }""");
    }

    @Test
    void should_leave_out_the_last_four_fields_when_cancel_is_requested() throws IOException {
        assertThat(json.write(new OrderCommandEvent("CANCEL:123", "CANCEL_REQUESTED", "exchange-intake", TIME, 1,
                123L, "ALFA", null, null, null, null))).isStrictlyEqualToJson("""
                { "eventId": "CANCEL:123", "eventType": "CANCEL_REQUESTED", "source": "exchange-intake",
                  "timestamp": "2026-12-25T03:00:00.123456Z", "version": 1, "orderId": 123, "symbol": "ALFA" }""");
    }

    @Test
    void should_have_null_and_not_zero_when_fields_are_missing() throws IOException {
        assertThat(json.parseObject("{}")).hasAllNullFieldsOrProperties();
    }
}
