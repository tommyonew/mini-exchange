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
class DepositRequestTest {

    private static final String JSON_OF_THE_SPEC = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";
    private static final String LONGEST_ID = "d".repeat(64);
    private static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();

    @Autowired
    private ObjectMapper mapper;

    @Test
    void should_read_the_json_of_the_spec() throws IOException {
        assertThat(mapper.readValue(JSON_OF_THE_SPEC, DepositRequest.class))
                .isEqualTo(new DepositRequest("d-1", 7L, "IDR", 1_000_000L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"depositId", "accountId", "asset", "amount"})
    void should_report_field_as_missing_when_json_does_not_have_it(String field) throws IOException {
        ObjectNode json = (ObjectNode) mapper.readTree(JSON_OF_THE_SPEC);
        json.remove(field);

        assertThat(VALIDATOR.validate(mapper.treeToValue(json, DepositRequest.class)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString(field))
                .satisfies(error -> assertThat(error.getConstraintDescriptor().getAnnotation())
                        .isInstanceOf(NotNull.class));
    }

    @ParameterizedTest
    @CsvSource({
        "'', 7, 1000000, depositId", "d.1, 7, 1000000, depositId", "'d-1\n', 7, 1000000, depositId",
        "d-1, 0, 1000000, accountId", "d-1, -1, 1000000, accountId",
        "d-1, 7, 0, amount", "d-1, 7, 1000000000000001, amount"})
    void should_report_field_when_out_of_range(String depositId, long accountId, long amount, String field) {
        assertThat(VALIDATOR.validate(new DepositRequest(depositId, accountId, "IDR", amount)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString(field));
    }

    @Test
    void should_report_deposit_id_when_it_is_too_long() {
        assertThat(VALIDATOR.validate(new DepositRequest(LONGEST_ID + "d", 7L, "IDR", 1_000_000L)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString("depositId"));
    }

    @ParameterizedTest
    @CsvSource({"d, 1, 1", "az-AZ_09, 7, 1000000000000000"})
    void should_report_nothing_when_values_are_on_the_edge(String depositId, long accountId, long amount) {
        assertThat(VALIDATOR.validate(new DepositRequest(depositId, accountId, "IDR", amount))).isEmpty();
    }

    @Test
    void should_report_nothing_when_deposit_id_has_64_characters() {
        assertThat(VALIDATOR.validate(new DepositRequest(LONGEST_ID, 7L, "IDR", 1_000_000L))).isEmpty();
    }

    /** PostgreSQL cannot store this character, not even in a search. */
    @ParameterizedTest
    @ValueSource(strings = {"\0", "ALFA\0", "\0ALFA", "AL\nFA\0"})
    void should_report_asset_when_it_has_a_nul_character(String asset) {
        assertThat(VALIDATOR.validate(new DepositRequest("d-1", 7L, asset, 1_000_000L)))
                .singleElement()
                .satisfies(error -> assertThat(error.getPropertyPath()).hasToString("asset"));
    }

    /** The table of instruments decides which asset exists, not the format. */
    @ParameterizedTest
    @ValueSource(strings = {"", "NOPE", "no pe", "AL\nFA", "A LONG NAME THAT NO COLUMN COULD HOLD"})
    void should_report_nothing_when_asset_is_unknown(String asset) {
        assertThat(VALIDATOR.validate(new DepositRequest("d-1", 7L, asset, 1_000_000L))).isEmpty();
    }
}
