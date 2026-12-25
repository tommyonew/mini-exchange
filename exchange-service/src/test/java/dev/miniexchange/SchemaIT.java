package dev.miniexchange;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The database refuses wrong rows by itself, whatever the Java code does (section 4.1). */
class SchemaIT extends IntegrationTest {

    @BeforeEach
    void openAccounts() {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
    }

    /** The sum is wrong, or it is zero only over two assets, or only over two transactions. */
    @ParameterizedTest
    @ValueSource(strings = {
        "('DEPOSIT:a', 1, 0, 'IDR', 'AVAILABLE', -100), ('DEPOSIT:a', 2, 7, 'IDR',  'AVAILABLE', 90)",
        "('DEPOSIT:a', 1, 0, 'IDR', 'AVAILABLE', -100), ('DEPOSIT:a', 2, 7, 'ALFA', 'AVAILABLE', 100)",
        "('DEPOSIT:a', 1, 0, 'IDR', 'AVAILABLE', -100), ('DEPOSIT:b', 1, 7, 'IDR',  'AVAILABLE', 100)"})
    void should_refuse_ledger_lines_when_they_do_not_add_up_to_zero(String lines) {
        insertLedgerTransaction("DEPOSIT:a");
        insertLedgerTransaction("DEPOSIT:b");

        assertThatThrownBy(() -> insertLedgerLines(lines)).hasMessageContaining("is unbalanced for");

        assertThat(rows("ledger_entry")).isEmpty();
    }

    @Test
    void should_refuse_ledger_transaction_when_reference_repeats() {
        insertLedgerTransaction("DEPOSIT:a");

        assertThatThrownBy(() -> insertLedgerTransaction("DEPOSIT:a")).hasMessageContaining("ledger_txn_pkey");

        assertThat(rows("ledger_txn")).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({"-101, 0", "0, -51"})
    void should_refuse_negative_balance_when_account_is_not_external(long availableChange, long heldChange) {
        jdbc.update("INSERT INTO balance (account_id, asset, available, held) VALUES (7, 'IDR', 100, 50)");

        assertThatThrownBy(() -> jdbc.update("UPDATE balance SET available = available + ?, held = held + ?",
                availableChange, heldChange)).hasMessageContaining("ck_balance_not_negative");

        assertThat(rows("balance")).containsExactly(
                Map.of("account_id", 7L, "asset", "IDR", "available", 100L, "held", 50L));
    }

    @Test
    void should_accept_negative_balance_when_account_is_external() {
        assertThatCode(() -> jdbc.update("INSERT INTO balance (account_id, asset, available) VALUES (0, 'IDR', -100)"))
                .doesNotThrowAnyException();

        assertThat(rows("balance")).containsExactly(
                Map.of("account_id", 0L, "asset", "IDR", "available", -100L, "held", 0L));
    }

    @ParameterizedTest
    @CsvSource({
        "ledger_txn,   UPDATE ledger_txn SET created_at = now() + interval '1 day'",
        "ledger_txn,   DELETE FROM ledger_txn",
        "ledger_entry, UPDATE ledger_entry SET amount = 2 * amount",
        "ledger_entry, DELETE FROM ledger_entry",
        "trade,        UPDATE trade SET price = price + 1",
        "trade,        DELETE FROM trade"})
    void should_refuse_change_when_row_is_ledger_or_trade(String table, String change) {
        insertLedgerTransaction("DEPOSIT:a");
        insertLedgerLines("('DEPOSIT:a', 1, 0, 'IDR', 'AVAILABLE', -100),"
                + " ('DEPOSIT:a', 2, 7, 'IDR', 'AVAILABLE', 100)");
        insertTrade(1, insertOrder(7, "a"), insertOrder(8, "a"));
        List<Map<String, Object>> before = rows(table);

        assertThatThrownBy(() -> jdbc.update(change)).hasMessageContaining(table + " is append-only");

        assertThat(rows(table)).isNotEmpty().isEqualTo(before);
    }

    @Test
    void should_refuse_second_order_when_client_order_id_repeats() {
        insertOrder(7, "a");
        insertOrder(7, "b");
        insertOrder(8, "a");

        assertThatThrownBy(() -> insertOrder(7, "a")).hasMessageContaining("uq_orders_client_id");

        assertThat(rows("orders")).hasSize(3);
    }

    @Test
    void should_refuse_second_trade_when_same_two_orders_meet_again() {
        long maker = insertOrder(7, "maker");
        long otherMaker = insertOrder(7, "other-maker");
        long taker = insertOrder(8, "taker");
        insertTrade(1, maker, taker);
        insertTrade(2, otherMaker, taker);

        assertThatThrownBy(() -> insertTrade(3, maker, taker)).hasMessageContaining("uq_trade_pair");

        assertThat(rows("trade")).extracting(trade -> trade.get("seq")).containsExactly(1L, 2L);
    }

    /** The order asks for 10 shares. */
    @ParameterizedTest
    @CsvSource({
        "ACCEPTED,         ,  1",
        "ACCEPTED,         1, 0",
        "OPEN,             1, 1",
        "OPEN,             ,  0",
        "PARTIALLY_FILLED, 1, 0",
        "PARTIALLY_FILLED, 1, 10",
        "FILLED,           1, 9",
        "FILLED,           1, 11",
        "CANCELLED,        1, -1",
        "CANCELLED,        1, 10"})
    void should_refuse_status_when_filled_quantity_does_not_fit(String status, Long engineSeq, long filledQuantity) {
        insertOrder(7, "a");

        assertThatThrownBy(() -> updateOrder(status, engineSeq, filledQuantity))
                .hasMessageContaining("ck_orders_status");

        assertThat(rows("orders")).singleElement()
                .extracting("status", "engine_seq", "filled_quantity").containsExactly("ACCEPTED", null, 0L);
    }

    @ParameterizedTest
    @CsvSource({
        "OPEN,             1, 0",
        "PARTIALLY_FILLED, 1, 1",
        "PARTIALLY_FILLED, 1, 9",
        "FILLED,           1, 10",
        "CANCELLED,        1, 0",
        "CANCELLED,        1, 9"})
    void should_accept_status_when_filled_quantity_fits(String status, Long engineSeq, long filledQuantity) {
        insertOrder(7, "a");

        assertThatCode(() -> updateOrder(status, engineSeq, filledQuantity)).doesNotThrowAnyException();

        assertThat(rows("orders")).singleElement()
                .extracting("status", "engine_seq", "filled_quantity")
                .containsExactly(status, engineSeq, filledQuantity);
    }

    private List<Map<String, Object>> rows(String table) {
        return jdbc.queryForList("SELECT * FROM " + table);
    }

    private void insertLedgerTransaction(String ref) {
        jdbc.update("INSERT INTO ledger_txn (ref, kind, created_at) VALUES (?, 'DEPOSIT', now())", ref);
    }

    private void insertLedgerLines(String lines) {
        jdbc.update("INSERT INTO ledger_entry (txn_ref, line_no, account_id, asset, bucket, amount) VALUES " + lines);
    }

    private long insertOrder(long accountId, String clientOrderId) {
        return jdbc.queryForObject("""
                INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
                VALUES (?, ?, 'ALFA', 'BUY', 9100, 10, now()) RETURNING id
                """, Long.class, accountId, clientOrderId);
    }

    private void updateOrder(String status, Long engineSeq, long filledQuantity) {
        jdbc.update("UPDATE orders SET status = ?, engine_seq = ?, filled_quantity = ?",
                status, engineSeq, filledQuantity);
    }

    private void insertTrade(long seq, long makerOrderId, long takerOrderId) {
        jdbc.update("""
                INSERT INTO trade (partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity,
                                   executed_at)
                VALUES (0, ?, 1, 'ALFA', ?, ?, 9100, 10, now())
                """, seq, makerOrderId, takerOrderId);
    }
}
