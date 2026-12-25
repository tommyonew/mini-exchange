package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.exception.DepositIdReusedException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;

/** Section 4.5 against the real database. */
class DepositIT extends IntegrationTest {

    private static final Deposit DEPOSIT = new Deposit("d-1", 7, "IDR", 1_000_000);
    private static final Instant LATER = Instant.parse("2026-12-25T04:00:00Z");

    private static final int ROUNDS = 50;
    private static final int THREADS = 10;

    private final ExecutorService threads = Executors.newFixedThreadPool(THREADS);

    @Autowired
    private DepositUseCase deposits;

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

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

    @Test
    void should_change_nothing_when_same_deposit_repeats() {
        deposits.execute(DEPOSIT);
        clock.set(LATER);

        assertThat(deposits.execute(DEPOSIT)).isFalse();

        assertOnlyTheFirstDepositIsStored();
    }

    @ParameterizedTest
    @MethodSource("depositsWithTheSameId")
    void should_fail_when_deposit_id_has_other_content(Deposit other) {
        deposits.execute(DEPOSIT);
        clock.set(LATER);

        assertThatThrownBy(() -> deposits.execute(other))
                .isInstanceOf(DepositIdReusedException.class)
                .hasMessageContaining("d-1");

        assertOnlyTheFirstDepositIsStored();
    }

    static Stream<Named<Deposit>> depositsWithTheSameId() {
        return Stream.of(
                Named.of("another account", new Deposit("d-1", 8, "IDR", 1_000_000)),
                Named.of("another asset", new Deposit("d-1", 7, "ALFA", 1_000_000)),
                Named.of("another amount", new Deposit("d-1", 7, "IDR", 1_000_001)));
    }

    /**
     * Each round sends two deposits to one account. For the first one the account is new, so the threads wait for each
     * other when they open it. For the second one it exists, so they meet at the deposit itself.
     */
    @Test
    void should_deposit_once_when_ten_threads_send_the_same_id() {
        for (int round = 1; round <= ROUNDS; round++) {
            for (Deposit deposit : List.of(
                    new Deposit("first-" + round, 100 + round, "IDR", 500),
                    new Deposit("second-" + round, 100 + round, "IDR", 300))) {
                assertThat(sendTogether(Collections.nCopies(THREADS, deposit)))
                        .as("answers to %s", deposit)
                        .extracting(Future::get)
                        .hasSize(10).containsOnlyOnce("new").containsOnly("new", "repeated");
            }
        }

        assertThat(accounts()).hasSize(50);
        assertThat(storedDeposits()).hasSize(100);
        assertThat(ledger()).hasSize(200);
        assertThat(balances()).hasSize(51).contains("0 IDR -40000 0")
                .filteredOn(balance -> balance.endsWith(" IDR 800 0")).hasSize(50);
    }

    /** All accounts are new. The nine that come too late stay unknown. */
    @Test
    void should_store_one_deposit_when_ten_threads_send_the_same_id_for_different_accounts() {
        for (int round = 1; round <= ROUNDS; round++) {
            String depositId = "d-" + round;
            List<Deposit> sameId = LongStream.range(100 * round, 100 * round + THREADS)
                    .mapToObj(accountId -> new Deposit(depositId, accountId, "IDR", 500))
                    .toList();

            assertThat(sendTogether(sameId))
                    .as("answers of round %d", round)
                    .extracting(Future::get)
                    .hasSize(10).containsOnlyOnce("new").containsOnly("new", "refused");
        }

        List<Long> owners = jdbc.queryForList("SELECT account_id FROM deposit ORDER BY account_id", Long.class);
        assertThat(owners).hasSize(50);
        assertThat(jdbc.queryForList("SELECT id FROM account WHERE id <> 0 ORDER BY id", Long.class)).isEqualTo(owners);
        assertThat(ledger()).hasSize(100);
        assertThat(balances()).hasSize(51).contains("0 IDR -25000 0")
                .containsAll(owners.stream().map(accountId -> accountId + " IDR 500 0").toList());
    }

    /** The account is new, and it stays unknown. */
    @ParameterizedTest
    @ValueSource(strings = {"NOPE", "alfa", "idr", "IDR ", ""})
    void should_fail_when_asset_is_unknown(String asset) {
        assertThatThrownBy(() -> deposits.execute(new Deposit("d-1", 7, asset, 1_000_000)))
                .isInstanceOf(SymbolNotFoundException.class);

        assertThat(accounts()).isEmpty();
        assertThat(storedDeposits()).isEmpty();
        assertThat(ledger()).isEmpty();
        assertThat(balances()).isEmpty();
    }

    /** Starts one thread for each deposit at the same moment and waits until each one has an answer. */
    private List<Future<String>> sendTogether(List<Deposit> sameId) {
        CyclicBarrier start = new CyclicBarrier(sameId.size());
        List<Future<String>> answers = sameId.stream()
                .map(deposit -> threads.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return answerTo(deposit);
                }))
                .toList();
        assertThat(answers).allSatisfy(answer -> assertThat(answer).succeedsWithin(Duration.ofSeconds(10)));
        return answers;
    }

    /** Only the expected error is an answer. Any other one fails the test. */
    private String answerTo(Deposit deposit) {
        try {
            return deposits.execute(deposit) ? "new" : "repeated";
        } catch (DepositIdReusedException e) {
            return "refused";
        }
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
