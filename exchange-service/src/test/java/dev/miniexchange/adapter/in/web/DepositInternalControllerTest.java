package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static dev.miniexchange.adapter.in.web.WebTestSetup.assertUnknown;
import static dev.miniexchange.adapter.in.web.WebTestSetup.change;
import static dev.miniexchange.adapter.in.web.WebTestSetup.remove;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.fasterxml.jackson.core.JsonProcessingException;
import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.exception.DepositIdReusedException;
import dev.miniexchange.domain.exception.ExchangeException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.ledger.Deposit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

@WebMvcTest(DepositInternalController.class)
@Import(WebTestSetup.class)
class DepositInternalControllerTest {

    private static final String DEPOSIT = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";

    @Autowired
    private MockMvcTester http;

    @MockitoBean
    private DepositUseCase deposits;

    @Test
    void should_return_201_when_new() {
        given(deposits.execute(new Deposit("d-1", 7, "IDR", 1_000_000))).willReturn(true);

        assertThat(deposit(DEPOSIT)).hasStatus(201).hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo(DEPOSIT);
    }

    @Test
    void should_return_200_when_repeated() {
        given(deposits.execute(new Deposit("d-1", 7, "IDR", 1_000_000))).willReturn(false);

        assertThat(deposit(DEPOSIT)).hasStatus(200).hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo(DEPOSIT);
    }

    @ParameterizedTest
    @MethodSource
    void should_return_the_status_of_the_spec(ExchangeException error, int status, String code) {
        given(deposits.execute(any())).willThrow(error);

        assertError(deposit(DEPOSIT), status, code, "The reason");
    }

    static Stream<Arguments> should_return_the_status_of_the_spec() {
        return Stream.of(
                arguments(new SymbolNotFoundException("The reason"), 404, "SYMBOL_NOT_FOUND"),
                arguments(new DepositIdReusedException("The reason"), 409, "DEPOSIT_ID_REUSED"));
    }

    @ParameterizedTest
    @CsvSource({
        "depositId, '\"\"'", "depositId, '\"d.1\"'", "depositId, '\"d-1\\n\"'",
        "accountId, 0", "accountId, -1",
        "asset, '\"\\u0000\"'", "asset, '\"IDR\\u0000\"'",
        "amount, 0", "amount, -1", "amount, 1000000000000001"})
    void should_return_400_when_field_is_out_of_range(String field, String value) throws JsonProcessingException {
        assertNotAllowed(change(DEPOSIT, field, value), field);
    }

    @Test
    void should_return_400_when_deposit_id_is_too_long() throws JsonProcessingException {
        assertNotAllowed(change(DEPOSIT, "depositId", '"' + "d".repeat(65) + '"'), "depositId");
    }

    @ParameterizedTest
    @ValueSource(strings = {"depositId", "accountId", "asset", "amount"})
    void should_return_400_when_a_field_is_missing(String field) throws JsonProcessingException {
        assertNotAllowed(remove(DEPOSIT, field), field);
        assertNotAllowed(change(DEPOSIT, field, "null"), field);
    }

    @ParameterizedTest
    @CsvSource({"accountId, 7.5", "accountId, 7.0", "amount, 1000000.7", "amount, 1000000.0"})
    void should_return_400_when_number_has_decimals(String field, String value) throws JsonProcessingException {
        assertNotAllowed(change(DEPOSIT, field, value), field);
    }

    @ParameterizedTest
    @MethodSource
    void should_return_400_when_field_has_a_wrong_type(String field, String value) throws JsonProcessingException {
        assertNotAllowed(change(DEPOSIT, field, value), field);
    }

    /** The last number is one more than a long can hold. */
    static Stream<Arguments> should_return_400_when_field_has_a_wrong_type() {
        Stream<Arguments> numbers = Stream.of("accountId", "amount").flatMap(field ->
                Stream.of("\"100\"", "\"\"", "\" \"", "true", "false", "[100]", "{}", "9223372036854775808")
                        .map(value -> arguments(field, value)));
        Stream<Arguments> texts = Stream.of("depositId", "asset").flatMap(field ->
                Stream.of("0", "5", "5.5", "true", "false", "[\"IDR\"]", "{}").map(value -> arguments(field, value)));
        return Stream.concat(numbers, texts);
    }

    /** In the last three rows, more text follows the deposit, or a field comes twice. */
    @ParameterizedTest
    @ValueSource(strings = {
        "", "null", "{", "deposit", "[]", "[" + DEPOSIT + "]", "5", "\"deposit\"", "{ \"accountId\": 7, }",
        DEPOSIT + "}", DEPOSIT + DEPOSIT, "{ \"amount\": 1, \"amount\": 2 }"})
    void should_return_400_when_body_is_not_json(String body) {
        assertRefused(body, "The body is missing or is not a valid JSON object");
    }

    @Test
    void should_hide_details_when_error_is_unexpected() {
        given(deposits.execute(any())).willThrow(new DataAccessResourceFailureException("INSERT INTO deposit failed"));

        assertUnknown(deposit(DEPOSIT));
    }

    /** Spring refuses both before the use case runs, so nothing is stored. */
    @Test
    void should_return_415_or_406_and_store_nothing_when_client_does_not_use_json() {
        assertThat(http.post().uri("/internal/api/v1/deposits").header("Content-Type", "application/yaml")
                .content("{ depositId: d-1, accountId: 7, asset: IDR, amount: 1000000.7 }")).hasStatus(415);
        assertThat(http.post().uri("/internal/api/v1/deposits").header("Accept", "text/plain")
                .contentType(APPLICATION_JSON).content(DEPOSIT)).hasStatus(406);

        verifyNoInteractions(deposits);
    }

    private void assertNotAllowed(String json, String field) {
        assertRefused(json, "Missing or not allowed: " + field);
    }

    private void assertRefused(String body, String message) {
        assertError(deposit(body), 400, "VALIDATION_FAILED", message);
        verifyNoInteractions(deposits);
    }

    private MvcTestResult deposit(String json) {
        return http.post().uri("/internal/api/v1/deposits").contentType(APPLICATION_JSON).content(json).exchange();
    }
}
