package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.application.port.out.SaveOrderPort;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.IntegrationTest;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;

/** The repositories of the intake against the real database. PlaceOrderIT tests them together. */
class OrderRepositoriesIT extends IntegrationTest {

    private static final Instant ACCEPTED = Instant.parse("2026-12-25T09:00:00.000001Z");
    private static final Instant PROCESSED = Instant.parse("2026-12-25T09:00:01.000002Z");

    @BeforeEach
    void openAccounts() {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
    }

    @Nested
    class Insert {

        @Autowired
        private SaveOrderPort orders;

        /** Only an unknown account is an error of the client. The service checks the symbol before it inserts. */
        @ParameterizedTest
        @CsvSource({"NOPE, orders_symbol_fkey", "LONGER-THAN-12, value too long"})
        void should_stay_an_unexpected_error_when_something_else_breaks(String symbol, String message) {
            PlaceOrderCommand order =
                    new PlaceOrderCommand("a-1", new OrderTerms(7, symbol, Side.SELL, 9_000, 300));

            assertThatThrownBy(() -> orders.insertIfAbsent(order, ACCEPTED))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining(message);

            assertThat(jdbc.queryForObject("SELECT count(*) FROM orders", Long.class)).isZero();
        }
    }

    @Nested
    class Find {

        @Autowired
        private LoadOrderPort orders;

        @Test
        void should_find_order_when_it_was_processed() {
            insertOrder(8, "a-1");
            long id = insertOrder(7, "a-1");
            insertOrder(7, "a-2");
            jdbc.update("""
                    UPDATE orders SET status = 'CANCELLED', filled_quantity = 120, engine_seq = 5,
                                      processed_at = '2026-12-25T09:00:01.000002Z' WHERE id = ?
                    """, id);
            OrderView expected = new OrderView(id, "a-1", new OrderTerms(7, "GAMA", Side.SELL, 9_000, 300), 120,
                    OrderStatus.CANCELLED, ACCEPTED, PROCESSED);

            assertThat(orders.findById(id)).contains(expected);
            assertThat(orders.findByClientOrderId(7, "a-1")).contains(expected);
        }

        @Test
        void should_have_no_processed_time_when_order_still_waits() {
            long id = insertOrder(7, "a-1");

            assertThat(orders.findById(id)).contains(new OrderView(id, "a-1",
                    new OrderTerms(7, "GAMA", Side.SELL, 9_000, 300), 0, OrderStatus.ACCEPTED, ACCEPTED, null));
        }

        @Test
        void should_find_nothing_when_order_is_unknown() {
            long id = insertOrder(7, "a-1");

            assertThat(orders.findById(id + 1)).isEmpty();
            assertThat(orders.findByClientOrderId(7, "a-2")).isEmpty();
            assertThat(orders.findByClientOrderId(8, "a-1")).isEmpty();
        }
    }

    @Nested
    class Append {

        @Autowired
        private AppendOutboxPort outbox;

        @Test
        void should_keep_the_first_command_when_it_is_appended_again() {
            long id = insertOrder(7, "a-1");
            OrderCommand cancel = new OrderCommand.Cancel("CANCEL:" + id, id);

            outbox.appendIfAbsent(cancel, "GAMA", 1, ACCEPTED);
            outbox.appendIfAbsent(cancel, "GAMA", 1, PROCESSED);

            assertThat(jdbc.queryForList("""
                    SELECT concat_ws(' ', event_id, order_id, partition_id, message_key,
                                     created_at AT TIME ZONE 'UTC', payload::json ->> 'timestamp') FROM outbox
                    """, String.class)).containsExactly("CANCEL:" + id + " " + id
                            + " 1 GAMA 2026-12-25 09:00:00.000001 2026-12-25T09:00:00.000001Z");
        }
    }

    private long insertOrder(long accountId, String clientOrderId) {
        return jdbc.queryForObject("""
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                VALUES (?, ?, 'GAMA', 'SELL', 9000, 300, '2026-12-25T09:00:00.000001Z') RETURNING id
                """, Long.class, accountId, clientOrderId);
    }
}
