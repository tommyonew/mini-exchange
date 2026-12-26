package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

/** A number in the path or the query. Otherwise a typing error could cancel the order of somebody else. */
@WebMvcTest
@Import(WebTestSetup.class)
class PlainNumberTest {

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
    void should_return_400_when_number_is_not_written_plainly(HttpMethod method, String uri, String field,
                                                              String number) {
        assertError(http.method(method).uri(uri, number).exchange(), 400, "VALIDATION_FAILED",
                "Missing or not allowed: " + field);

        verifyNoInteractions(requestCancel, getOrder, findOrder, getBalances);
    }

    /** The last two are 83 in Arabic and in wide digits. */
    static Stream<Arguments> should_return_400_when_number_is_not_written_plainly() {
        return Stream.of("0x53", "0X53", "#53", "-0x53", "+83", "083", "-083", "00", "-0", " 83", "83 ", "8 3", "8\t3",
                        "83L", "8_3", "8,3", "--83", "-", "\u0668\u0663", "\uff18\uff13")
                .flatMap(number -> Stream.of(
                        Arguments.of(HttpMethod.GET, "/api/v1/orders/{id}", "orderId", number),
                        Arguments.of(HttpMethod.POST, "/api/v1/orders/{id}/cancel", "orderId", number),
                        Arguments.of(HttpMethod.GET, "/api/v1/orders?accountId={id}&clientOrderId=a-1", "accountId",
                                number),
                        Arguments.of(HttpMethod.GET, "/api/v1/accounts/{id}/balances", "accountId", number)));
    }

    /** Nobody could know which of the two accounts is meant. */
    @Test
    void should_return_400_when_account_id_comes_twice() {
        assertError(http.get().uri("/api/v1/orders?accountId=7&accountId=8&clientOrderId=a-1").exchange(), 400,
                "VALIDATION_FAILED", "Missing or not allowed: accountId");

        verifyNoInteractions(findOrder);
    }

    /** A negative id and the edges of a long are numbers. No order has them. */
    @ParameterizedTest
    @ValueSource(longs = {0, 1, 83, 100, -1, -83, Long.MAX_VALUE, Long.MIN_VALUE})
    void should_look_for_the_order_when_number_is_written_plainly(long orderId) {
        given(getOrder.execute(anyLong())).willThrow(new OrderNotFoundException("The reason"));

        assertError(http.get().uri("/api/v1/orders/" + orderId).exchange(), 404, "ORDER_NOT_FOUND", "The reason");

        verify(getOrder).execute(orderId);
    }
}
