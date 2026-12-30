package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;

/** Rule 1: the order, its hold and its command are stored together or not at all. */
class PlaceOrderRollbackIT extends IntegrationTest {

    @Autowired
    private ExchangeSteps steps;

    /** The command is the last thing that the intake stores. Here the table refuses it. */
    @Test
    void should_store_nothing_when_the_command_cannot_be_stored() {
        steps.deposit(7, "IDR", 1_000_000);
        jdbc.execute("ALTER TABLE outbox ADD CONSTRAINT ck_refuse_every_row CHECK (id < 0)");
        try {
            assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100)))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("ck_refuse_every_row");
        } finally {
            jdbc.execute("ALTER TABLE outbox DROP CONSTRAINT ck_refuse_every_row");
        }

        assertThat(rows("orders")).isZero();
        assertThat(rows("ledger_txn WHERE kind = 'HOLD'")).isZero();
        assertThat(rows("outbox")).isZero();
        assertThat(rows("balance WHERE account_id = 7 AND available = 1000000 AND held = 0")).isEqualTo(1);
    }

    private long rows(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class);
    }
}
