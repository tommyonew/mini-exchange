package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** The count of the orders that wait for the engine. */
class BacklogRepositoryIT extends IntegrationTest {

    @Autowired
    private BacklogJdbcRepository backlog;

    /** Two orders wait, of two accounts and two partitions. The other four have been at the engine. */
    @Test
    void should_count_only_the_orders_that_wait_for_the_engine() {
        jdbc.execute("""
                INSERT INTO account (id, created_at) VALUES (7, now()), (8, now());
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, filled_quantity,
                                    status, engine_seq, accepted_at)
                VALUES (7, 'a-1', 'ALFA', 'BUY',  9100, 100,   0, 'ACCEPTED',         NULL, now()),
                       (8, 'a-1', 'KAPA', 'SELL', 9100, 100,   0, 'ACCEPTED',         NULL, now()),
                       (7, 'a-2', 'ALFA', 'BUY',  9100, 100,   0, 'OPEN',             1,    now()),
                       (7, 'a-3', 'ALFA', 'BUY',  9100, 100,  40, 'PARTIALLY_FILLED', 2,    now()),
                       (7, 'a-4', 'ALFA', 'BUY',  9100, 100, 100, 'FILLED',           3,    now()),
                       (7, 'a-5', 'ALFA', 'BUY',  9100, 100,   0, 'CANCELLED',        4,    now());
                """);

        assertThat(backlog.countWaiting()).isEqualTo(2);
    }

    @Test
    void should_count_nothing_when_there_is_no_order() {
        assertThat(backlog.countWaiting()).isZero();
    }
}
