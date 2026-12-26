package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static dev.miniexchange.adapter.in.web.WebTestSetup.assertUnknown;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import dev.miniexchange.domain.exception.BacklogFullException;
import dev.miniexchange.domain.exception.ClientOrderIdReusedException;
import dev.miniexchange.domain.exception.ExchangeException;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.exception.OrderAlreadyFilledException;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Instant;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** The replies of the order endpoints, with the examples of section 5.1. */
@WebMvcTest(OrderPublicController.class)
@Import(WebTestSetup.class)
class OrderPublicControllerTest {

    private static final Instant ACCEPTED_AT = Instant.parse("2026-12-25T03:00:00.123456Z");
    private static final Instant PROCESSED_AT = Instant.parse("2026-12-25T03:00:01.654321Z");

    private static final OrderTerms BUY = new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100);
    private static final OrderTerms SELL = new OrderTerms(8, "GAMA", Side.SELL, 9_000, 300);

    private static final String BUY_REQUEST = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY", "limitPrice": 9100,
              "quantity": 100 }""";
    private static final String ACCEPTED_BUY = """
            { "orderId": 123, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
              "limitPrice": 9100, "quantity": 100, "filledQuantity": 0, "status": "ACCEPTED",
              "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": null }""";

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

    @Nested
    class Place {

        @Test
        void should_return_201_when_new() {
            given(placeOrder.execute(new PlaceOrderCommand("a-1", BUY)))
                    .willReturn(new PlaceOrderResult(view(123, BUY, 0, OrderStatus.ACCEPTED, null), true));

            assertReply(place(BUY_REQUEST), 201, ACCEPTED_BUY);
        }

        /** The engine has traded a part of the order since the first request. */
        @Test
        void should_return_200_when_repeated() {
            given(placeOrder.execute(new PlaceOrderCommand("a-1", SELL))).willReturn(
                    new PlaceOrderResult(view(124, SELL, 40, OrderStatus.PARTIALLY_FILLED, PROCESSED_AT), false));

            MvcTestResult reply = place("""
                    { "accountId": 8, "clientOrderId": "a-1", "symbol": "GAMA", "side": "SELL", "limitPrice": 9000,
                      "quantity": 300 }""");

            assertReply(reply, 200, """
                    { "orderId": 124, "accountId": 8, "clientOrderId": "a-1", "symbol": "GAMA", "side": "SELL",
                      "limitPrice": 9000, "quantity": 300, "filledQuantity": 40, "status": "PARTIALLY_FILLED",
                      "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": "2026-12-25T03:00:01.654321Z" }""");
        }

        @ParameterizedTest
        @MethodSource
        void should_return_the_status_of_the_spec(ExchangeException error, int status, String code) {
            given(placeOrder.execute(any())).willThrow(error);

            assertError(place(BUY_REQUEST), status, code, "The reason");
        }

        static Stream<Arguments> should_return_the_status_of_the_spec() {
            return Stream.of(
                    arguments(new SymbolNotFoundException("The reason"), 404, "SYMBOL_NOT_FOUND"),
                    arguments(new AccountNotFoundException("The reason"), 404, "ACCOUNT_NOT_FOUND"),
                    arguments(new ClientOrderIdReusedException("The reason"), 409, "CLIENT_ORDER_ID_REUSED"),
                    arguments(new InsufficientFundsException("The reason"), 422, "INSUFFICIENT_FUNDS"),
                    arguments(new BacklogFullException("The reason"), 503, "BACKLOG_FULL"));
        }

        @Test
        void should_send_retry_after_when_backlog_is_full() {
            given(placeOrder.execute(any())).willThrow(new BacklogFullException("The reason"));

            assertThat(place(BUY_REQUEST)).hasStatus(503).hasHeader("Retry-After", "1");
        }

        /** Only a full backlog asks the client to send the same request again after a second. */
        @Test
        void should_not_send_retry_after_when_funds_are_too_low() {
            given(placeOrder.execute(any())).willThrow(new InsufficientFundsException("The reason"));

            assertThat(place(BUY_REQUEST)).hasStatus(422).doesNotContainHeader("Retry-After");
        }
    }

    @Nested
    class Cancel {

        /** The order is read after the cancel is stored. So the reply is never older than the cancel. */
        @Test
        void should_return_202_when_cancel_is_stored() {
            given(requestCancel.execute(123)).willReturn(CancelOutcome.STORED);
            given(getOrder.execute(123)).willReturn(view(123, BUY, 0, OrderStatus.ACCEPTED, null));

            assertReply(cancel(), 202, ACCEPTED_BUY);

            InOrder calls = inOrder(requestCancel, getOrder);
            calls.verify(requestCancel).execute(123);
            calls.verify(getOrder).execute(123);
        }

        @Test
        void should_return_200_when_order_is_already_cancelled() {
            given(requestCancel.execute(123)).willReturn(CancelOutcome.ALREADY_CANCELLED);
            given(getOrder.execute(123)).willReturn(view(123, BUY, 40, OrderStatus.CANCELLED, PROCESSED_AT));

            assertReply(cancel(), 200, """
                    { "orderId": 123, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                      "limitPrice": 9100, "quantity": 100, "filledQuantity": 40, "status": "CANCELLED",
                      "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": "2026-12-25T03:00:01.654321Z" }""");
        }

        @ParameterizedTest
        @MethodSource
        void should_return_the_status_of_the_spec(ExchangeException error, int status, String code) {
            given(requestCancel.execute(123)).willThrow(error);

            assertError(cancel(), status, code, "The reason");
        }

        static Stream<Arguments> should_return_the_status_of_the_spec() {
            return Stream.of(
                    arguments(new OrderNotFoundException("The reason"), 404, "ORDER_NOT_FOUND"),
                    arguments(new OrderAlreadyFilledException("The reason"), 409, "ORDER_ALREADY_FILLED"));
        }
    }

    @Nested
    class Find {

        @Test
        void should_return_200_when_order_id_exists() {
            given(getOrder.execute(123)).willReturn(view(123, BUY, 0, OrderStatus.ACCEPTED, null));

            assertReply(http.get().uri("/api/v1/orders/123").exchange(), 200, ACCEPTED_BUY);
        }

        @Test
        void should_return_200_when_client_order_id_exists() {
            given(findOrder.execute(7, "a-1")).willReturn(view(123, BUY, 0, OrderStatus.ACCEPTED, null));

            assertReply(http.get().uri("/api/v1/orders?accountId=7&clientOrderId=a-1").exchange(), 200, ACCEPTED_BUY);
        }

        /** Section 3.1 has no rule for an order id. So 0 and a negative number are only ids that nobody has. */
        @ParameterizedTest
        @ValueSource(strings = {"/123", "/0", "/-1", "?accountId=7&clientOrderId=a-1"})
        void should_return_the_status_of_the_spec(String search) {
            given(getOrder.execute(anyLong())).willThrow(new OrderNotFoundException("The reason"));
            given(findOrder.execute(anyLong(), any())).willThrow(new OrderNotFoundException("The reason"));

            assertError(http.get().uri("/api/v1/orders" + search).exchange(), 404, "ORDER_NOT_FOUND", "The reason");
        }
    }

    @Nested
    class Unexpected {

        private static final RuntimeException DATABASE_IS_DOWN =
                new DataAccessResourceFailureException("SELECT * FROM orders failed");

        @Test
        void should_hide_details_when_error_is_unexpected() {
            given(placeOrder.execute(any())).willThrow(DATABASE_IS_DOWN);
            given(getOrder.execute(123)).willThrow(DATABASE_IS_DOWN);
            given(findOrder.execute(7, "a-1")).willThrow(DATABASE_IS_DOWN);

            assertUnknown(place(BUY_REQUEST));
            assertUnknown(http.get().uri("/api/v1/orders/123").exchange());
            assertUnknown(http.get().uri("/api/v1/orders?accountId=7&clientOrderId=a-1").exchange());
        }

        /** The cancel is stored, and only the read after it fails. So the reply may not say that nothing is stored. */
        @Test
        void should_return_500_when_order_cannot_be_read_after_the_cancel() {
            given(requestCancel.execute(123)).willReturn(CancelOutcome.STORED);
            given(getOrder.execute(123)).willThrow(DATABASE_IS_DOWN);

            assertUnknown(cancel());
        }
    }

    /** Requests that fit no endpoint. Spring answers them before a controller is asked. */
    @Nested
    class NoEndpoint {

        @Test
        void should_keep_404_and_405_of_spring() {
            assertThat(http.get().uri("/api/v1/nothing")).hasStatus(404);
            assertThat(http.get().uri("/api/v1/orders/123/nothing")).hasStatus(404);
            assertThat(http.delete().uri("/api/v1/orders/123")).hasStatus(405).hasHeader("Allow", "GET");
            assertThat(http.get().uri("/api/v1/orders/123/cancel")).hasStatus(405).hasHeader("Allow", "POST");
        }

        /** A YAML reader comes with springdoc. It does not know the rules of section 5.4 and would cut 9100.7. */
        @ParameterizedTest
        @ValueSource(strings = {"text/plain", "application/yaml", "application/x-www-form-urlencoded"})
        void should_return_415_when_body_is_not_sent_as_json(String type) {
            assertThat(http.post().uri("/api/v1/orders").header("Content-Type", type).content("""
                    accountId: 7
                    clientOrderId: a-1
                    symbol: ALFA
                    side: BUY
                    limitPrice: 9100.7
                    quantity: 100
                    """)).hasStatus(415);

            verifyNoInteractions(placeOrder);
        }

        /** A 4xx reply says that nothing is stored. So Spring has to refuse before the use case runs. */
        @ParameterizedTest
        @ValueSource(strings = {"text/plain", "application/yaml", "wrong"})
        void should_return_406_and_store_nothing_when_client_does_not_accept_json(String type) {
            assertThat(http.post().uri("/api/v1/orders").header("Accept", type).contentType(APPLICATION_JSON)
                    .content(BUY_REQUEST)).hasStatus(406);
            assertThat(http.post().uri("/api/v1/orders/123/cancel").header("Accept", type)).hasStatus(406);

            verifyNoInteractions(placeOrder, requestCancel);
        }
    }

    private MvcTestResult place(String json) {
        return http.post().uri("/api/v1/orders").contentType(APPLICATION_JSON).content(json).exchange();
    }

    private MvcTestResult cancel() {
        return http.post().uri("/api/v1/orders/123/cancel").exchange();
    }

    private static void assertReply(MvcTestResult reply, int status, String json) {
        assertThat(reply).hasStatus(status).hasContentType(APPLICATION_JSON).bodyJson().isStrictlyEqualTo(json);
    }

    private static OrderView view(long orderId, OrderTerms terms, long filledQuantity, OrderStatus status,
                                  Instant processedAt) {
        return new OrderView(orderId, "a-1", terms, filledQuantity, status, ACCEPTED_AT, processedAt);
    }
}
