package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.BDDMockito.given;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.exception.BacklogFullException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** Every reply is JSON in UTF-8. An error while it is written would come after the order is stored. */
@WebMvcTest
@Import(WebTestSetup.class)
class ReplyFormatTest {

    private static final String ORDER = """
            { "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY", "limitPrice": 9100,
              "quantity": 100 }""";
    private static final String DEPOSIT = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";
    private static final String STORED_ORDER = """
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

    @MockitoBean
    private GetBalancesUseCase getBalances;

    @MockitoBean
    private DepositUseCase deposits;

    @ParameterizedTest
    @MethodSource
    void should_send_json_in_utf_8_when_client_names_another_format(Endpoint endpoint, String accept) {
        OrderView order = new OrderView(123, "a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100), 0,
                OrderStatus.ACCEPTED, Instant.parse("2026-12-25T03:00:00.123456Z"), null);
        given(placeOrder.execute(any())).willReturn(new PlaceOrderResult(order, true));
        given(requestCancel.execute(anyLong())).willReturn(CancelOutcome.STORED);
        given(getOrder.execute(anyLong())).willReturn(order);
        given(findOrder.execute(anyLong(), any())).willReturn(order);
        given(getBalances.execute(anyLong())).willReturn(List.of(new BalanceView("IDR", 90_000, 910_000)));
        given(deposits.execute(any())).willReturn(true);

        assertThat(send(endpoint, accept)).hasStatus(endpoint.status()).hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo(endpoint.reply());
    }

    static Stream<Arguments> should_send_json_in_utf_8_when_client_names_another_format() {
        return Stream.of(
                new Endpoint(HttpMethod.POST, "/api/v1/orders", ORDER, 201, STORED_ORDER),
                new Endpoint(HttpMethod.POST, "/api/v1/orders/123/cancel", "", 202, STORED_ORDER),
                new Endpoint(HttpMethod.GET, "/api/v1/orders/123", "", 200, STORED_ORDER),
                new Endpoint(HttpMethod.GET, "/api/v1/orders?accountId=7&clientOrderId=a-1", "", 200, STORED_ORDER),
                new Endpoint(HttpMethod.GET, "/api/v1/accounts/7/balances", "", 200, """
                        [ { "asset": "IDR", "available": 90000, "held": 910000 } ]"""),
                new Endpoint(HttpMethod.POST, "/internal/api/v1/deposits", DEPOSIT, 201, DEPOSIT))
                .flatMap(endpoint -> formats().map(accept -> Arguments.of(endpoint, accept)));
    }

    /** Without the header Retry-After and the body, the client could not know that nothing is stored. */
    @ParameterizedTest
    @MethodSource("formats")
    void should_send_the_error_in_json_when_client_names_another_format(String accept) {
        given(placeOrder.execute(any())).willThrow(new BacklogFullException("The reason"));

        MvcTestResult reply = send(new Endpoint(HttpMethod.POST, "/api/v1/orders", ORDER, 503, ""), accept);

        WebTestSetup.assertError(reply, 503, "BACKLOG_FULL", "The reason");
        assertThat(reply).hasHeader("Retry-After", "1");
    }

    @ParameterizedTest
    @MethodSource("formats")
    void should_send_an_unexpected_error_in_json_when_client_names_another_format(String accept) {
        given(placeOrder.execute(any())).willThrow(new IllegalStateException("The connection is closed"));

        WebTestSetup.assertUnknown(send(new Endpoint(HttpMethod.POST, "/api/v1/orders", ORDER, 500, ""), accept));
    }

    /** All of them accept JSON. The last three prefer another format, and the service could write two of these. */
    static Stream<String> formats() {
        return Stream.of(
                "application/json;charset=ISO-8859-1", "application/json;charset=UTF-16",
                "application/json;charset=UTF-16BE", "application/json;charset=UTF-32",
                "application/json;charset=windows-1252", "application/json; CHARSET=\"iso-8859-1\"; q=0.9",
                "application/*;charset=ISO-8859-1", "*/*;charset=ISO-8859-1",
                "application/json;charset=ISO-8859-1, */*",
                "application/problem+json, application/json;q=0.5", "application/yaml, */*;q=0.5",
                "text/html, application/json;q=0.5");
    }

    private MvcTestResult send(Endpoint endpoint, String accept) {
        return http.method(endpoint.method()).uri(endpoint.uri()).contentType(APPLICATION_JSON)
                .content(endpoint.body()).header("Accept", accept).exchange();
    }

    record Endpoint(HttpMethod method, String uri, String body, int status, String reply) { }
}
