package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.inOrder;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** The replies of the order endpoints when all goes well, with the examples of section 5.1. */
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

    /** The order is read after the cancel is stored. So the reply shows a state that is not older than the cancel. */
    @Test
    void should_return_202_when_cancel_is_stored() {
        given(requestCancel.execute(123)).willReturn(CancelOutcome.STORED);
        given(getOrder.execute(123)).willReturn(view(123, BUY, 0, OrderStatus.ACCEPTED, null));

        assertReply(http.post().uri("/api/v1/orders/123/cancel").exchange(), 202, ACCEPTED_BUY);

        InOrder calls = inOrder(requestCancel, getOrder);
        calls.verify(requestCancel).execute(123);
        calls.verify(getOrder).execute(123);
    }

    @Test
    void should_return_200_when_order_is_already_cancelled() {
        given(requestCancel.execute(123)).willReturn(CancelOutcome.ALREADY_CANCELLED);
        given(getOrder.execute(123)).willReturn(view(123, BUY, 40, OrderStatus.CANCELLED, PROCESSED_AT));

        assertReply(http.post().uri("/api/v1/orders/123/cancel").exchange(), 200, """
                { "orderId": 123, "accountId": 7, "clientOrderId": "a-1", "symbol": "ALFA", "side": "BUY",
                  "limitPrice": 9100, "quantity": 100, "filledQuantity": 40, "status": "CANCELLED",
                  "acceptedAt": "2026-12-25T03:00:00.123456Z", "processedAt": "2026-12-25T03:00:01.654321Z" }""");
    }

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

    private MvcTestResult place(String json) {
        return http.post().uri("/api/v1/orders").contentType(APPLICATION_JSON).content(json).exchange();
    }

    private static void assertReply(MvcTestResult reply, int status, String json) {
        assertThat(reply).hasStatus(status).hasContentType(APPLICATION_JSON).bodyJson().isStrictlyEqualTo(json);
    }

    private static OrderView view(long orderId, OrderTerms terms, long filledQuantity, OrderStatus status,
                                  Instant processedAt) {
        return new OrderView(orderId, "a-1", terms, filledQuantity, status, ACCEPTED_AT, processedAt);
    }
}
