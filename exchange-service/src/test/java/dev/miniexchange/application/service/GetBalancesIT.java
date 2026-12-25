package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class GetBalancesIT extends IntegrationTest {

    @Autowired
    private GetBalancesUseCase balances;

    @BeforeEach
    void openAccounts() {
        jdbc.update("""
                INSERT INTO account (id, created_at) VALUES (7, '2026-12-25T03:00:00Z'), (8, '2026-12-25T03:00:00Z')
                """);
    }

    /** The rows are not stored in the order of the list. The list also has an asset that is used up. */
    @Test
    void should_list_all_assets_of_the_account() {
        jdbc.update("""
                INSERT INTO balance (account_id, asset, available, held)
                VALUES (7, 'KAPA', 30, 0), (7, 'ALFA', 0, 0), (8, 'BETA', 5, 0), (7, 'IDR', 90000, 910000)
                """);

        assertThat(balances.execute(7)).containsExactly(
                new BalanceView("ALFA", 0, 0),
                new BalanceView("IDR", 90_000, 910_000),
                new BalanceView("KAPA", 30, 0));
    }

    @Test
    void should_fail_when_account_has_no_balance_row() {
        jdbc.update("INSERT INTO balance (account_id, asset, available, held) VALUES (8, 'IDR', 5, 0)");

        assertThatThrownBy(() -> balances.execute(7))
                .isInstanceOf(AccountNotFoundException.class)
                .hasMessageContaining("7");

        assertThat(jdbc.queryForList("SELECT account_id FROM balance", Long.class)).containsExactly(8L);
    }
}
