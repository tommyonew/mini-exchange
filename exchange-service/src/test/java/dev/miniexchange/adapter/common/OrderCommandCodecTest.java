package dev.miniexchange.adapter.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Instant;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The Kafka message, written and read. */
class OrderCommandCodecTest {

    private static final Instant TIME = Instant.parse("2026-12-25T03:00:00.123456Z");

    private static final OrderCommand PLACE =
            new OrderCommand.Place("PLACE:123", 123, new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
    private static final OrderCommand CANCEL = new OrderCommand.Cancel("CANCEL:123", 123);

    private static final String PLACE_JSON = """
            {"eventId":"PLACE:123","eventType":"ORDER_PLACED","source":"exchange-intake",\
            "timestamp":"2026-12-25T03:00:00.123456Z","version":1,"orderId":123,"symbol":"ALFA",\
            "accountId":7,"side":"BUY","limitPrice":9100,"quantity":100}""";
    private static final String CANCEL_JSON = """
            {"eventId":"CANCEL:123","eventType":"CANCEL_REQUESTED","source":"exchange-intake",\
            "timestamp":"2026-12-25T03:00:00.123456Z","version":1,"orderId":123,"symbol":"ALFA"}""";

    private final OrderCommandCodec codec = new OrderCommandCodec();

    @Nested
    class Write {

        /** Compares the texts, so the order of the fields counts too. */
        @Test
        void should_write_the_json_of_the_spec() {
            assertThat(codec.write(PLACE, "ALFA", TIME)).isEqualTo(PLACE_JSON);
        }

        @Test
        void should_leave_out_the_last_four_fields_when_command_is_a_cancel() {
            assertThat(codec.write(CANCEL, "ALFA", TIME)).isEqualTo(CANCEL_JSON);
        }
    }

    @Nested
    class Read {

        @ParameterizedTest
        @MethodSource("dev.miniexchange.adapter.common.OrderCommandCodecTest#commands")
        void should_read_back_what_it_wrote(OrderCommand command) {
            assertThat(codec.read(codec.write(command, "ALFA", TIME))).isEqualTo(command);
        }

        /** The message can still be turned into a command, so an order is not skipped because of it. */
        @Test
        void should_read_the_command_when_message_has_an_extra_field() {
            assertThat(codec.read(change(PLACE_JSON, "comment", "\"new\""))).isEqualTo(PLACE);
        }

        @ParameterizedTest
        @NullSource
        @ValueSource(strings = {"", " ", "null", "{", "PLACE:123", "123", "[]", "{}", PLACE_JSON + "}",
            PLACE_JSON + PLACE_JSON, "[" + PLACE_JSON + "]"})
        void should_fail_when_json_is_broken(String json) {
            assertRefused(json);
        }

        @ParameterizedTest
        @ValueSource(strings = {"eventId", "eventType", "source", "timestamp", "version", "orderId", "symbol",
            "accountId", "side", "limitPrice", "quantity"})
        void should_fail_when_a_field_is_missing(String field) {
            assertRefused(remove(PLACE_JSON, field));
            assertRefused(change(PLACE_JSON, field, "null"));
        }

        @ParameterizedTest
        @ValueSource(strings = {"eventId", "eventType", "source", "timestamp", "version", "orderId", "symbol"})
        void should_fail_when_a_field_of_a_cancel_is_missing(String field) {
            assertRefused(remove(CANCEL_JSON, field));
            assertRefused(change(CANCEL_JSON, field, "null"));
        }

        /** Jackson would turn most of these values into the right type and say nothing. */
        @ParameterizedTest
        @CsvSource(quoteCharacter = '\'', delimiter = '|', textBlock = """
                eventId    | 123
                eventId    | {}
                eventType  | 1
                source     | 5
                source     | true
                timestamp  | 1766631600
                timestamp  | 1766631600.5
                timestamp  | "1766631600"
                timestamp  | "yesterday"
                timestamp  | ""
                version    | "1"
                version    | 1.0
                version    | true
                orderId    | "123"
                orderId    | 123.0
                orderId    | ""
                orderId    | [123]
                symbol     | 5
                symbol     | 5.5
                symbol     | false
                accountId  | "7"
                accountId  | 7.5
                accountId  | true
                accountId  | 99999999999999999999
                side       | 0
                side       | "0"
                side       | "buy"
                side       | ""
                limitPrice | "9100"
                limitPrice | 9100.7
                limitPrice | 9.1e3
                quantity   | "100"
                quantity   | 100.0
                quantity   | {}
                """)
        void should_fail_when_a_field_has_the_wrong_type(String field, String value) {
            assertRefused(change(PLACE_JSON, field, value));
        }

        @ParameterizedTest
        @ValueSource(strings = {"ORDER_CHANGED", "PLACE", "order_placed", ""})
        void should_fail_when_event_type_is_unknown(String eventType) {
            assertRefused(change(PLACE_JSON, "eventType", "\"" + eventType + "\""));
        }

        @Test
        void should_fail_when_version_is_unknown() {
            assertRefused(change(PLACE_JSON, "version", "2"));
            assertRefused(change(CANCEL_JSON, "version", "0"));
        }

        @ParameterizedTest
        @CsvSource({"accountId, 0", "accountId, -7", "limitPrice, 0", "limitPrice, 100000001", "quantity, 0",
            "quantity, 10000001"})
        void should_fail_when_a_value_is_out_of_range(String field, String value) {
            assertRefused(change(PLACE_JSON, field, value));
        }

        @ParameterizedTest
        @ValueSource(strings = {"PLACE:124", "CANCEL:123", "HOLD:123", "PLACE:0123", "PLACE:", "123", ""})
        void should_fail_when_event_id_does_not_fit_the_place(String eventId) {
            assertRefused(change(PLACE_JSON, "eventId", "\"" + eventId + "\""));
        }

        @ParameterizedTest
        @ValueSource(strings = {"CANCEL:124", "PLACE:123"})
        void should_fail_when_event_id_does_not_fit_the_cancel(String eventId) {
            assertRefused(change(CANCEL_JSON, "eventId", "\"" + eventId + "\""));
        }

        private void assertRefused(String json) {
            assertThatIllegalArgumentException().as("message %s", json).isThrownBy(() -> codec.read(json));
        }
    }

    static Stream<OrderCommand> commands() {
        return Stream.of(PLACE, CANCEL,
                new OrderCommand.Place("PLACE:9000000000", 9_000_000_000L,
                        new OrderTerms(8_000_000_000L, "ALFA", Side.SELL, 100_000_000, 10_000_000)));
    }

    private static String remove(String json, String field) {
        ObjectNode event = (ObjectNode) parse(json);
        assertThat(event.remove(field)).as("removed field").isNotNull();
        return event.toString();
    }

    /** The value is JSON, so a text needs its quotes. */
    private static String change(String json, String field, String value) {
        return ((ObjectNode) parse(json)).set(field, parse(value)).toString();
    }

    private static JsonNode parse(String json) {
        try {
            return new ObjectMapper().readTree(json);
        } catch (JsonProcessingException e) {
            throw new AssertionError("The test itself has broken JSON: " + json, e);
        }
    }
}
