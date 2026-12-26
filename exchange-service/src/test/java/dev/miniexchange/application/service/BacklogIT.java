package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.domain.exception.BacklogFullException;
import dev.miniexchange.domain.exception.ClientOrderIdReusedException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;

/** Step 2 of section 4.2: what the intake answers while too many orders wait for the engine. */
class BacklogIT extends IntegrationTest {

    /** Needs 910,000 rupiah. */
    private static final OrderTerms BUY = new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100);

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private BacklogGuard backlog;

    /** All integration tests share one guard. A full one would refuse the orders of the next class. */
    @AfterEach
    void emptyTheBacklog() {
        jdbc.execute("TRUNCATE orders CASCADE");
        backlog.recount();
    }

    @Test
    void should_refuse_new_order_when_backlog_is_full() {
        steps.deposit(7, "IDR", 1_000_000);
        letOrdersWait(20_000);

        assertThatThrownBy(() -> steps.placeOrder("a-1", BUY)).isInstanceOf(BacklogFullException.class);
    }

    /** The accepted order is number 20,000. */
    @Test
    void should_accept_new_order_when_one_place_is_left() {
        steps.deposit(7, "IDR", 2_000_000);
        letOrdersWait(19_999);

        assertThat(steps.placeOrder("a-1", BUY).created()).isTrue();

        backlog.recount();
        assertThatThrownBy(() -> steps.placeOrder("a-2", BUY)).isInstanceOf(BacklogFullException.class);
    }

    /** The engine has traded a part since the first request, so the answer must come from the database. */
    @Test
    void should_answer_repeat_when_backlog_is_full() {
        steps.deposit(7, "IDR", 1_000_000);
        long id = steps.placeOrder("a-1", BUY).order().orderId();
        jdbc.update("""
                UPDATE orders SET status = 'PARTIALLY_FILLED', filled_quantity = 40, engine_seq = 5,
                                  processed_at = '2026-12-25T03:00:01.654321Z' WHERE id = ?
                """, id);
        letOrdersWait(20_000);
        List<String> stored = everything();

        PlaceOrderResult repeated = steps.placeOrder("a-1", BUY);

        assertThat(repeated).isEqualTo(new PlaceOrderResult(new OrderView(id, "a-1", BUY, 40,
                OrderStatus.PARTIALLY_FILLED, Instant.parse("2026-12-25T03:00:00.123456Z"),
                Instant.parse("2026-12-25T03:00:01.654321Z")), false));
        assertThat(everything()).isEqualTo(stored);
    }

    @ParameterizedTest
    @CsvSource({"BETA, BUY, 9100, 100", "ALFA, SELL, 9100, 100", "ALFA, BUY, 9101, 100", "ALFA, BUY, 9100, 99"})
    void should_fail_when_repeat_has_other_terms_and_backlog_is_full(String symbol, Side side, long limitPrice,
                                                                     long quantity) {
        steps.deposit(7, "IDR", 1_000_000);
        steps.placeOrder("a-1", BUY);
        letOrdersWait(20_000);
        List<String> stored = everything();

        assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, symbol, side, limitPrice, quantity)))
                .isInstanceOf(ClientOrderIdReusedException.class)
                .hasMessageContaining("a-1");

        assertThat(everything()).isEqualTo(stored);
    }

    /** The engine takes one of the 20,000 orders. */
    @Test
    void should_accept_again_when_backlog_has_shrunk() {
        steps.deposit(7, "IDR", 1_000_000);
        letOrdersWait(20_000);
        assertThatThrownBy(() -> steps.placeOrder("a-1", BUY)).isInstanceOf(BacklogFullException.class);
        jdbc.update("""
                UPDATE orders SET status = 'OPEN', engine_seq = 1, processed_at = now()
                WHERE account_id = 9 AND client_order_id = 'w-1'
                """);
        backlog.recount();

        assertThat(steps.placeOrder("a-1", BUY).created()).isTrue();

        assertThat(rows("orders WHERE account_id = 7 AND client_order_id = 'a-1'")).isEqualTo(1);
        assertThat(rows("ledger_txn WHERE kind = 'HOLD'")).isEqualTo(1);
        assertThat(rows("balance WHERE account_id = 7 AND available = 90000 AND held = 910000")).isEqualTo(1);
        assertThat(rows("outbox")).isEqualTo(1);
    }

    /**
     * Account 7 has the money and has used only the id a-1. Account 8 sends the id and the terms of account 7.
     * Account 9 has no money, and account 10 does not exist: the backlog comes before both errors.
     */
    @ParameterizedTest
    @CsvSource({"7, a-2", "8, a-1", "9, a-1", "10, a-1"})
    void should_store_nothing_when_refused(long accountId, String clientOrderId) {
        steps.deposit(7, "IDR", 2_000_000);
        steps.deposit(8, "IDR", 1_000_000);
        steps.placeOrder("a-1", BUY);
        letOrdersWait(20_000);
        List<String> stored = everything();
        OrderTerms terms = new OrderTerms(accountId, "ALFA", Side.BUY, 9_100, 100);

        assertThatThrownBy(() -> steps.placeOrder(clientOrderId, terms)).isInstanceOf(BacklogFullException.class);

        assertThat(everything()).isEqualTo(stored);
    }

    @Test
    void should_name_the_unknown_symbol_when_backlog_is_full() {
        steps.deposit(7, "IDR", 1_000_000);
        letOrdersWait(20_000);

        assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, "NOPE", Side.BUY, 9_100, 100)))
                .isInstanceOf(SymbolNotFoundException.class);
    }

    /** Orders of account 9 that the engine has not seen, and one count of them. */
    private void letOrdersWait(int orders) {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (9, now())");
        jdbc.update("""
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                SELECT 9, 'w-' || number, 'ALFA', 'BUY', 9100, 100, now() FROM generate_series(1, ?) number
                """, orders);
        backlog.recount();
    }

    private long rows(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class);
    }

    /** One text for each table that TX-1 writes. It changes with every row and every column. */
    private List<String> everything() {
        return Stream.of("account", "orders", "ledger_txn", "ledger_entry", "balance", "outbox")
                .map(table -> jdbc.queryForObject("""
                        SELECT '%1$s: ' || count(*) || ' ' || md5(string_agg(line::text, ',' ORDER BY line::text))
                        FROM %1$s line
                        """.formatted(table), String.class))
                .toList();
    }
}
