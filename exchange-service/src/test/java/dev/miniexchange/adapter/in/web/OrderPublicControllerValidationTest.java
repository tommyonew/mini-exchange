package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static dev.miniexchange.adapter.in.web.WebTestSetup.change;
import static dev.miniexchange.adapter.in.web.WebTestSetup.remove;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import com.fasterxml.jackson.core.JsonProcessingException;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** Requests to the order endpoints that break section 3.1 or have a wrong type. None of them reaches a use case. */
@WebMvcTest(OrderPublicController.class)
@Import(WebTestSetup.class)
class OrderPublicControllerValidationTest {

    private static final String ORDER = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY", "limitPrice": 9100,
              "quantity": 100 }""";
    private static final String ID_WITH_65_CHARACTERS =
            "a123456789b123456789c123456789d123456789e123456789f123456789-1234";

    @Autowired
    private MockMvcTester http;

    @MockitoBean
    private PlaceOrderUseCase placeOrder;

    @MockitoBean
    private RequestCancelUseCase requestCancel;

    @MockitoBean
    private GetOrderUseCase getOrder;

    @MockitoBean
    private FindOrderUseCase findOrder;

    @AfterEach
    void the_exchange_was_not_asked() {
        verifyNoInteractions(placeOrder, requestCancel, getOrder, findOrder);
    }

    @Nested
    class Place {

        @ParameterizedTest
        @CsvSource({
            "accountId, 0", "accountId, -1",
            "clientOrderId, '\"\"'", "clientOrderId, '\"a.1\"'", "clientOrderId, '\"a-1\\n\"'",
            "symbol, '\"\\u0000\"'", "symbol, '\"ALFA\\u0000\"'",
            "side, '\"HOLD\"'", "side, '\"buy\"'", "side, '\"\"'",
            "limitPrice, 0", "limitPrice, -1", "limitPrice, 100000001",
            "quantity, 0", "quantity, -1", "quantity, 10000001"})
        void should_return_400_when_field_is_out_of_range(String field, String value) throws JsonProcessingException {
            assertNotAllowed(place(change(ORDER, field, value)), field);
        }

        @Test
        void should_return_400_when_client_order_id_is_too_long() throws JsonProcessingException {
            assertNotAllowed(place(change(ORDER, "clientOrderId", '"' + ID_WITH_65_CHARACTERS + '"')),
                    "clientOrderId");
        }

        @ParameterizedTest
        @ValueSource(strings = {"accountId", "clientOrderId", "symbol", "side", "limitPrice", "quantity"})
        void should_return_400_when_a_field_is_missing(String field) throws JsonProcessingException {
            assertNotAllowed(place(remove(ORDER, field)), field);
            assertNotAllowed(place(change(ORDER, field, "null")), field);
        }

        @Test
        void should_name_every_field_when_many_are_wrong() {
            assertNotAllowed(place("{}"), "accountId, clientOrderId, limitPrice, quantity, side, symbol");
        }

        @ParameterizedTest
        @CsvSource({
            "accountId, 7.5", "accountId, 7.0", "limitPrice, 9100.7", "limitPrice, 9100.0",
            "quantity, 100.5", "quantity, 100.0"})
        void should_return_400_when_number_has_decimals(String field, String value) throws JsonProcessingException {
            assertNotAllowed(place(change(ORDER, field, value)), field);
        }

        @ParameterizedTest
        @MethodSource
        void should_return_400_when_field_has_a_wrong_type(String field, String value) throws JsonProcessingException {
            assertNotAllowed(place(change(ORDER, field, value)), field);
        }

        /** The last number is one more than a long can hold. */
        static Stream<Arguments> should_return_400_when_field_has_a_wrong_type() {
            Stream<Arguments> numbers = Stream.of("accountId", "limitPrice", "quantity").flatMap(field ->
                    Stream.of("\"100\"", "\"\"", "\" \"", "true", "false", "[100]", "{}", "9223372036854775808")
                            .map(value -> arguments(field, value)));
            Stream<Arguments> texts = Stream.of("clientOrderId", "symbol", "side").flatMap(field ->
                    Stream.of("0", "5", "5.5", "true", "false", "[\"BUY\"]", "{}")
                            .map(value -> arguments(field, value)));
            return Stream.concat(numbers, texts);
        }

        /** In the last two rows, more text follows the order. */
        @ParameterizedTest
        @ValueSource(strings = {
            "", "null", "{", "order", "[]", "[" + ORDER + "]", "5", "\"order\"", "{ \"accountId\": 7, }",
            ORDER + "}", ORDER + ORDER})
        void should_return_400_when_body_is_not_json(String body) {
            assertNoJsonObject(place(body));
        }

        /** Otherwise the client could not know which quantity counts. */
        @Test
        void should_return_400_when_a_field_comes_twice() {
            assertNoJsonObject(place(ORDER.replace("{", "{ \"quantity\": 200, ")));
            assertNoJsonObject(place(ORDER.replace("}", ", \"quantity\": 200 }")));
        }
    }

    @Nested
    class PathAndQuery {

        @ParameterizedTest
        @ValueSource(strings = {"abc", "1.5", "9223372036854775808"})
        void should_return_400_when_order_id_is_not_a_number(String orderId) {
            assertNotAllowed(http.get().uri("/api/v1/orders/{orderId}", orderId).exchange(), "orderId");
            assertNotAllowed(http.post().uri("/api/v1/orders/{orderId}/cancel", orderId).exchange(), "orderId");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "0", "-1", "abc", "7.5", "9223372036854775808"})
        void should_return_400_when_account_id_of_the_search_is_wrong(String accountId) {
            assertNotAllowed(find(accountId, "a-1"), "accountId");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "a.1", "a-1\n", "a\0", ID_WITH_65_CHARACTERS})
        void should_return_400_when_client_order_id_of_the_search_is_wrong(String clientOrderId) {
            assertNotAllowed(find("7", clientOrderId), "clientOrderId");
        }

        @Test
        void should_return_400_when_a_parameter_of_the_search_is_missing() {
            assertNotAllowed(http.get().uri("/api/v1/orders?clientOrderId=a-1").exchange(), "accountId");
            assertNotAllowed(http.get().uri("/api/v1/orders?accountId=7").exchange(), "clientOrderId");
        }

        private MvcTestResult find(String accountId, String clientOrderId) {
            return http.get().uri("/api/v1/orders").queryParam("accountId", accountId)
                    .queryParam("clientOrderId", clientOrderId).exchange();
        }
    }

    private MvcTestResult place(String json) {
        return http.post().uri("/api/v1/orders").contentType(APPLICATION_JSON).content(json).exchange();
    }

    private static void assertNotAllowed(MvcTestResult reply, String fields) {
        assertError(reply, 400, "VALIDATION_FAILED", "Missing or not allowed: " + fields);
    }

    private static void assertNoJsonObject(MvcTestResult reply) {
        assertError(reply, 400, "VALIDATION_FAILED", "The body is missing or is not a valid JSON object");
    }
}
