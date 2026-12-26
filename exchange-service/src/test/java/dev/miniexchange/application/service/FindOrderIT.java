package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;

/** Two accounts use the same client order id. The engine has traded a part of the order of account 7 since then. */
class FindOrderIT extends IntegrationTest {

    private static final OrderTerms BUY = new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100);
    private static final OrderTerms SELL = new OrderTerms(8, "GAMA", Side.SELL, 9_000, 300);
    private static final Instant ACCEPTED = Instant.parse("2026-12-25T03:00:00.123456Z");

    @Autowired
    private ExchangeSteps steps;

    private OrderView tradedBuy;
    private OrderView waitingSell;

    @BeforeEach
    void placeTwoOrders() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.deposit(8, "GAMA", 300);
        long buyId = steps.placeOrder("a-1", BUY).order().orderId();
        long sellId = steps.placeOrder("a-1", SELL).order().orderId();
        jdbc.update("""
                UPDATE orders SET status = 'PARTIALLY_FILLED', filled_quantity = 40, engine_seq = 5,
                                  processed_at = '2026-12-25T03:00:01.654321Z' WHERE id = ?
                """, buyId);
        tradedBuy = new OrderView(buyId, "a-1", BUY, 40, OrderStatus.PARTIALLY_FILLED, ACCEPTED,
                Instant.parse("2026-12-25T03:00:01.654321Z"));
        waitingSell = new OrderView(sellId, "a-1", SELL, 0, OrderStatus.ACCEPTED, ACCEPTED, null);
    }

    @Nested
    class ById {

        @Autowired
        private GetOrderUseCase getOrder;

        @Test
        void should_find_by_id() {
            assertThat(getOrder.execute(tradedBuy.orderId())).isEqualTo(tradedBuy);
            assertThat(getOrder.execute(waitingSell.orderId())).isEqualTo(waitingSell);
        }

        /** The database never gives an id twice, so the next id belongs to no order. */
        @Test
        void should_fail_when_unknown() {
            long unknownId = waitingSell.orderId() + 1;
            List<String> stored = everything();

            assertThatThrownBy(() -> getOrder.execute(unknownId))
                    .isInstanceOf(OrderNotFoundException.class)
                    .hasMessage("Order " + unknownId + " does not exist");

            assertThat(everything()).isEqualTo(stored);
        }
    }

    @Nested
    class ByClientOrderId {

        @Autowired
        private FindOrderUseCase findOrder;

        @Test
        void should_find_by_client_order_id() {
            assertThat(findOrder.execute(7, "a-1")).isEqualTo(tradedBuy);
            assertThat(findOrder.execute(8, "a-1")).isEqualTo(waitingSell);
        }

        /** Nobody has a-2, only account 7 has b-1, and account 9 does not exist. */
        @ParameterizedTest
        @CsvSource({"7, a-2", "8, b-1", "9, a-1"})
        void should_fail_when_unknown(long accountId, String clientOrderId) {
            steps.placeOrder("b-1", new OrderTerms(7, "ALFA", Side.BUY, 900, 100));
            List<String> stored = everything();

            assertThatThrownBy(() -> findOrder.execute(accountId, clientOrderId))
                    .isInstanceOf(OrderNotFoundException.class)
                    .hasMessage("Account " + accountId + " has no order with this client order id");

            assertThat(everything()).isEqualTo(stored);
        }
    }

    private List<String> everything() {
        return Stream.of("account", "orders", "outbox", "ledger_txn", "ledger_entry", "balance")
                .flatMap(table -> jdbc.queryForList(
                        "SELECT '" + table + "' || t::text FROM " + table + " t ORDER BY 1", String.class).stream())
                .toList();
    }
}
