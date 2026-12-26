package dev.miniexchange.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotNull;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.json.JsonTest;

@JsonTest
class PlaceOrderRequestTest {

    private static final String JSON_OF_THE_SPEC = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
              "limitPrice": 9100, "quantity": 100 }""";
    private static final String LONGEST_ID = "a".repeat(64);
    private static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();

    @Autowired
    private ObjectMapper mapper;

    @Test
    void should_read_the_json_of_the_spec() throws IOException {
        assertThat(mapper.readValue(JSON_OF_THE_SPEC, PlaceOrderRequest.class))
                .isEqualTo(new PlaceOrderRequest(7L, "a-1", "ALFA", OrderSide.BUY, 9_100L, 100L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"accountId", "clientOrderId", "symbol", "side", "limitPrice", "quantity"})
    void should_report_field_as_missing_when_json_does_not_have_it(String field) throws IOException {
        ObjectNode json = (ObjectNode) mapper.readTree(JSON_OF_THE_SPEC);
        json.remove(field);

        assertThat(VALIDATOR.validate(mapper.treeToValue(json, PlaceOrderRequest.class)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString(field))
                .satisfies(error -> assertThat(error.getConstraintDescriptor().getAnnotation())
                        .isInstanceOf(NotNull.class));
    }

    @ParameterizedTest
    @CsvSource({
        "0, a-1, 9100, 100, accountId", "-1, a-1, 9100, 100, accountId",
        "7, '', 9100, 100, clientOrderId", "7, a.1, 9100, 100, clientOrderId", "7, 'a-1\n', 9100, 100, clientOrderId",
        "7, a-1, 0, 100, limitPrice", "7, a-1, 100000001, 100, limitPrice",
        "7, a-1, 9100, 0, quantity", "7, a-1, 9100, 10000001, quantity"})
    void should_report_field_when_out_of_range(long accountId, String clientOrderId, long limitPrice, long quantity,
                                               String field) {
        assertThat(VALIDATOR.validate(
                new PlaceOrderRequest(accountId, clientOrderId, "ALFA", OrderSide.BUY, limitPrice, quantity)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString(field));
    }

    @Test
    void should_report_client_order_id_when_it_is_too_long() {
        assertThat(VALIDATOR.validate(
                new PlaceOrderRequest(7L, LONGEST_ID + "a", "ALFA", OrderSide.BUY, 9_100L, 100L)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString("clientOrderId"));
    }

    @ParameterizedTest
    @CsvSource({"1, a, 1, 1", "7, az-AZ_09, 100000000, 10000000"})
    void should_report_nothing_when_values_are_on_the_edge(long accountId, String clientOrderId, long limitPrice,
                                                           long quantity) {
        assertThat(VALIDATOR.validate(
                new PlaceOrderRequest(accountId, clientOrderId, "ALFA", OrderSide.SELL, limitPrice, quantity)))
                .isEmpty();
    }

    @Test
    void should_report_nothing_when_client_order_id_has_64_characters() {
        assertThat(VALIDATOR.validate(new PlaceOrderRequest(7L, LONGEST_ID, "ALFA", OrderSide.BUY, 9_100L, 100L)))
                .isEmpty();
    }

    /** PostgreSQL cannot store this character, not even in a search. */
    @ParameterizedTest
    @ValueSource(strings = {"\0", "ALFA\0", "\0ALFA", "AL\nFA\0"})
    void should_report_symbol_when_it_has_a_nul_character(String symbol) {
        assertThat(VALIDATOR.validate(new PlaceOrderRequest(7L, "a-1", symbol, OrderSide.BUY, 9_100L, 100L)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString("symbol"));
    }

    /** The table of instruments decides which symbol exists, not the format. */
    @ParameterizedTest
    @ValueSource(strings = {"", "NOPE", "no pe", "AL\nFA", "A LONG NAME THAT NO COLUMN COULD HOLD"})
    void should_report_nothing_when_symbol_is_unknown(String symbol) {
        assertThat(VALIDATOR.validate(new PlaceOrderRequest(7L, "a-1", symbol, OrderSide.BUY, 9_100L, 100L))).isEmpty();
    }
}
