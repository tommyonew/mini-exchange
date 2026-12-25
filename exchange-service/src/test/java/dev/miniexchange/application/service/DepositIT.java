package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;

/** Section 4.5 against the real database. */
class DepositIT extends IntegrationTest {

    private static final Deposit DEPOSIT = new Deposit("d-1", 7, "IDR", 1_000_000);

    @Autowired
    private DepositUseCase deposits;

    @Test
    void should_store_deposit_and_balance_when_new() {
        assertThat(deposits.execute(DEPOSIT)).isTrue();

        assertOnlyTheFirstDepositIsStored();
    }

    /** The deposit and its posting are one transaction. Here the reference of the posting is already taken. */
    @Test
    void should_store_nothing_when_the_posting_fails() {
        jdbc.update("""
                INSERT INTO ledger_txn (ref, kind, created_at) VALUES ('DEPOSIT:d-1', 'DEPOSIT', '2026-01-01T00:00:00Z')
                """);

        assertThatThrownBy(() -> deposits.execute(DEPOSIT)).isInstanceOf(DuplicateKeyException.class);

        assertThat(accounts()).isEmpty();
        assertThat(storedDeposits()).isEmpty();
        assertThat(ledger()).containsExactly("DEPOSIT:d-1 DEPOSIT 2026-01-01 00:00:00");
        assertThat(balances()).isEmpty();
    }

    private void assertOnlyTheFirstDepositIsStored() {
        assertThat(accounts()).containsExactly("7 2026-12-25 03:00:00.123456");
        assertThat(storedDeposits()).containsExactly("d-1 7 IDR 1000000 2026-12-25 03:00:00.123456");
        assertThat(ledger()).containsExactly(
                "DEPOSIT:d-1 DEPOSIT 2026-12-25 03:00:00.123456 1 0 IDR AVAILABLE -1000000",
                "DEPOSIT:d-1 DEPOSIT 2026-12-25 03:00:00.123456 2 7 IDR AVAILABLE 1000000");
        assertThat(balances()).containsExactly(
                "0 IDR -1000000 0",
                "7 IDR 1000000 0");
    }

    /** Without account 0, which is always there. */
    private List<String> accounts() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', id, created_at AT TIME ZONE 'UTC') FROM account WHERE id <> 0 ORDER BY id
                """, String.class);
    }

    private List<String> storedDeposits() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', deposit_id, account_id, asset, amount, created_at AT TIME ZONE 'UTC')
                FROM deposit ORDER BY deposit_id
                """, String.class);
    }

    /** One text for each line, and one for a ledger transaction without lines. */
    private List<String> ledger() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', t.ref, t.kind, t.created_at AT TIME ZONE 'UTC', e.line_no, e.account_id, e.asset,
                                 e.bucket, e.amount)
                FROM ledger_txn t LEFT JOIN ledger_entry e ON e.txn_ref = t.ref ORDER BY t.ref, e.line_no
                """, String.class);
    }

    private List<String> balances() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', account_id, asset, available, held) FROM balance ORDER BY account_id, asset
                """, String.class);
    }
}
