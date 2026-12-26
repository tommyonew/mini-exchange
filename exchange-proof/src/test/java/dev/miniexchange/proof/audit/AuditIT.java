package dev.miniexchange.proof.audit;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The audit itself is tested here: each test plants one error of the table in section 6.1 in correct data. */
class AuditIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private PlatformTransactionManager transactions;

    private AuditRunner audit;
    private long filledBuy;
    private long partlyFilledBuy;
    private long openSell;
    private long cancelledSell;
    private long waitingBuy;

    /** ALFA belongs to partition 0. Its commands get the numbers 1 to 7, the last order still waits. */
    @BeforeEach
    void tradeWithTheUseCases() {
        audit = new AuditRunner(jdbc, transactions);
        steps.deposit(ALICE, "IDR", 2_000_000);
        steps.deposit(BOB, "ALFA", 300);
        long filledSell = place(BOB, Side.SELL, 9_000, 100);
        filledBuy = place(ALICE, Side.BUY, 9_100, 100);
        partlyFilledBuy = place(ALICE, Side.BUY, 8_000, 100);
        long sellBelowTheBuy = place(BOB, Side.SELL, 7_900, 40);
        openSell = place(BOB, Side.SELL, 9_400, 20);
        cancelledSell = place(BOB, Side.SELL, 9_500, 50);
        steps.requestCancel(cancelledSell);
        settleTheCommandsOfTheOutbox();
        waitingBuy = place(ALICE, Side.BUY, 8_000, 5);

        assertThat(rows("id, status, filled_quantity, engine_seq", "orders ORDER BY id")).containsExactly(
                filledSell + " FILLED 100 1", filledBuy + " FILLED 100 2",
                partlyFilledBuy + " PARTIALLY_FILLED 40 3", sellBelowTheBuy + " FILLED 40 4",
                openSell + " OPEN 0 5", cancelledSell + " CANCELLED 0 6", waitingBuy + " ACCEPTED 0");
        assertThat(rows("partition_id, seq, fill_no, price, quantity, taker_order_id", "trade ORDER BY seq"))
                .containsExactly("0 2 1 9000 100 " + filledBuy, "0 4 1 8000 40 " + sellBelowTheBuy);
    }

    @Test
    void should_be_clean_when_data_is_correct() {
        assertThat(audit.audit()).isEmpty();
    }

    /** Line 2 is the money of the seller. */
    @Test
    void should_report_the_expected_query_when_one_ledger_line_is_deleted() {
        assertThat(auditAfter(() -> change(
                "DELETE FROM ledger_entry WHERE txn_ref = 'TRADE:0:2:1' AND line_no = 2")))
                .contains(new AuditFinding("I1", "TRADE:0:2:1 IDR -900000"));
    }

    @Test
    void should_report_the_expected_query_when_a_ledger_transaction_has_no_lines() {
        assertThat(auditAfter(() -> change(
                "INSERT INTO ledger_txn (ref, kind, created_at) VALUES ('RELEASE:0', 'RELEASE', now())")))
                .contains(new AuditFinding("I1", "RELEASE:0"));
    }

    @Test
    void should_report_the_expected_query_when_one_rupiah_is_added_to_a_balance() {
        assertThat(auditAfter(() -> changeBalance(ALICE, "IDR", 1, 0)))
                .contains(new AuditFinding("I2", "7 IDR"));
    }

    /** Bob has 140 free shares. The CHECK is back after the rollback, or later tests would run without it. */
    @Test
    void should_report_the_expected_query_when_a_balance_is_negative() {
        assertThat(auditAfter(() -> {
            jdbc.execute("ALTER TABLE balance DROP CONSTRAINT ck_balance_not_negative");
            changeBalance(BOB, "ALFA", -141, 0);
        })).contains(new AuditFinding("I3", "8 ALFA"));

        assertThat(rows("conname", "pg_constraint WHERE conname = 'ck_balance_not_negative'")).hasSize(1);
    }

    @Test
    void should_report_the_expected_query_when_one_filled_share_is_forgotten() {
        assertThat(auditAfter(() -> change(
                "UPDATE orders SET filled_quantity = filled_quantity - 1 WHERE id = ?", partlyFilledBuy)))
                .contains(new AuditFinding("I4", partlyFilledBuy + " filled 39 traded 40"));
    }

    @Test
    void should_report_the_expected_query_when_an_order_is_cancelled_without_a_release() {
        assertThat(auditAfter(() -> change("UPDATE orders SET status = 'CANCELLED' WHERE id = ?", openSell)))
                .contains(new AuditFinding("I5", "8 ALFA"));
    }

    /** Everything adds up to zero, so no other query can see it. */
    @Test
    void should_report_the_expected_query_when_a_false_trade_is_balanced() {
        assertThat(auditAfter(() -> {
            change("INSERT INTO ledger_txn (ref, kind, created_at) VALUES ('TRADE:0:9:1', 'TRADE', now())");
            change("""
                    INSERT INTO ledger_entry (txn_ref, line_no, account_id, asset, bucket, amount)
                    VALUES ('TRADE:0:9:1', 1, 7, 'IDR', 'AVAILABLE', -500),
                           ('TRADE:0:9:1', 2, 8, 'IDR', 'AVAILABLE', 500)
                    """);
            changeBalance(ALICE, "IDR", -500, 0);
            changeBalance(BOB, "IDR", 500, 0);
        })).containsExactlyInAnyOrder(
                new AuditFinding("I6", "extra TRADE:0:9:1 IDR -500"),
                new AuditFinding("I6", "extra TRADE:0:9:1 IDR 500"));
    }

    /** The trade and the orders are stored, but its ledger lines and its changes of the balances are not. */
    @Test
    void should_report_the_expected_query_when_a_trade_was_never_settled() {
        assertThat(auditAfter(() -> {
            change("DELETE FROM ledger_entry WHERE txn_ref = 'TRADE:0:4:1'");
            change("DELETE FROM ledger_txn WHERE ref = 'TRADE:0:4:1'");
            changeBalance(ALICE, "IDR", 0, 320_000);
            changeBalance(BOB, "IDR", -320_000, 0);
            changeBalance(BOB, "ALFA", 0, 40);
            changeBalance(ALICE, "ALFA", -40, 0);
        })).contains(
                new AuditFinding("I6", "missing TRADE:0:4:1 IDR -320000"),
                new AuditFinding("I6", "missing TRADE:0:4:1 IDR 320000"),
                new AuditFinding("I6", "missing TRADE:0:4:1 ALFA -40"),
                new AuditFinding("I6", "missing TRADE:0:4:1 ALFA 40"));
    }

    @Test
    void should_report_the_expected_query_when_a_deposit_row_is_removed() {
        String depositId = jdbc.queryForObject("SELECT deposit_id FROM deposit WHERE account_id = 7", String.class);

        assertThat(auditAfter(() -> change("DELETE FROM deposit WHERE deposit_id = ?", depositId)))
                .contains(new AuditFinding("I6", "extra DEPOSIT:" + depositId + " IDR 2000000"));
    }

    @Test
    void should_report_the_expected_query_when_a_trade_price_is_changed() {
        assertThat(auditAfter(() -> change("UPDATE trade SET price = price + 1 WHERE seq = 2")))
                .contains(new AuditFinding("I7", "0:2:1"));
    }

    /** The best buy in the book is 8,000. */
    @Test
    void should_report_the_expected_query_when_a_resting_buy_is_above_a_resting_sell() {
        assertThat(auditAfter(() -> change("UPDATE orders SET limit_price = 7999 WHERE id = ?", openSell)))
                .contains(new AuditFinding("I8", "ALFA"));
    }

    @Test
    void should_report_the_expected_query_when_a_processed_command_is_forgotten() {
        assertThat(auditAfter(() -> change(
                "DELETE FROM processed_event WHERE event_id = ?", "PLACE:" + filledBuy)))
                .contains(new AuditFinding("I9", "order " + filledBuy));
    }

    @Test
    void should_report_the_expected_query_when_an_order_has_no_command() {
        assertThat(auditAfter(() -> change("DELETE FROM outbox WHERE event_id = ?", "PLACE:" + filledBuy)))
                .contains(new AuditFinding("I9", "order " + filledBuy));
    }

    /** The cancel had the number 7. Now 7 is missing, although the partition also counted to 8. */
    @Test
    void should_report_the_expected_query_when_the_sequence_has_a_gap() {
        assertThat(auditAfter(() -> {
            change("UPDATE processed_event SET seq = 8 WHERE event_id = ?", "CANCEL:" + cancelledSell);
            change("UPDATE engine_partition SET last_seq = 8 WHERE partition_id = 0");
        })).contains(new AuditFinding("I9", "partition 0"));
    }

    /** The order agrees with the wrong number, and the partition still counts seven commands up to 7. */
    @Test
    void should_report_the_expected_query_when_a_number_0_hides_a_gap_in_the_sequence() {
        assertThat(auditAfter(() -> {
            change("UPDATE processed_event SET seq = 0 WHERE event_id = ?", "PLACE:" + openSell);
            change("UPDATE orders SET engine_seq = 0 WHERE id = ?", openSell);
        })).contains(new AuditFinding("I9", "partition 0"));
    }

    @Test
    void should_report_the_expected_query_when_a_cancelled_order_is_open_again() {
        assertThat(auditAfter(() -> change("UPDATE orders SET status = 'OPEN' WHERE id = ?", cancelledSell)))
                .contains(new AuditFinding("I10", "order " + cancelledSell));
    }

    /** The cancel got the next number, 8. The order still waits, so I9 expects no processed place command. */
    @Test
    void should_report_the_expected_query_when_a_cancel_was_processed_before_its_place_command() {
        assertThat(auditAfter(() -> {
            change("INSERT INTO processed_event (event_id, partition_id, seq, processed_at) VALUES (?, 0, 8, now())",
                    "CANCEL:" + waitingBuy);
            change("UPDATE engine_partition SET last_seq = 8 WHERE partition_id = 0");
        })).contains(new AuditFinding("I10", "order " + waitingBuy));
    }

    /** The audit joins this transaction, which never commits. It is clean before the error and after the rollback. */
    private List<AuditFinding> auditAfter(Runnable plantedError) {
        assertThat(audit.audit()).as("before the planted error").isEmpty();
        List<AuditFinding> findings = new TransactionTemplate(transactions).execute(status -> {
            status.setRollbackOnly();
            jdbc.execute("SET LOCAL session_replication_role = replica");
            plantedError.run();
            return audit.audit();
        });
        assertThat(audit.audit()).as("after the rollback").isEmpty();
        return findings;
    }

    private void change(String sql, Object... values) {
        assertThat(jdbc.update(sql, values)).as("rows changed by %s", sql).isPositive();
    }

    private void changeBalance(long accountId, String asset, long available, long held) {
        change("UPDATE balance SET available = available + ?, held = held + ? WHERE account_id = ? AND asset = ?",
                available, held, accountId, asset);
    }

    private long place(long accountId, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, "ALFA", side, limitPrice, quantity))
                .order().orderId();
    }

    /** What the relay and the consumer do. The engine is new, because the one of Spring may know another test. */
    private void settleTheCommandsOfTheOutbox() {
        List<OrderCommand> commands = rows("payload", "outbox ORDER BY id").stream().map(codec::read).toList();
        new RunEngineService(claimPartition, settleBatch, clock).execute(0, commands);
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
