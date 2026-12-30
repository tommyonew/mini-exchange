package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.PostingKind;
import dev.miniexchange.domain.ledger.PostingLine;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;

class LedgerIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final Instant AT = Instant.parse("2026-12-25T04:05:06.789012Z");

    private static final int ROUNDS = 50;

    private final ExecutorService threads = Executors.newCachedThreadPool();

    @Autowired
    private PostLedgerPort ledger;

    @Autowired
    private TransactionTemplate transaction;

    @BeforeEach
    void openAccounts() {
        jdbc.update("INSERT INTO account (id, created_at) VALUES (7, now()), (8, now())");
    }

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    @Test
    void should_write_lines_and_balances() {
        post(deposit("d-1", ALICE, "IDR", 1_000_000));
        post(Postings.hold(2, buy(ALICE, 9_100, 100)));

        assertThat(transactions()).containsExactly(
                "DEPOSIT:d-1 DEPOSIT 2026-12-25 04:05:06.789012",
                "HOLD:2 HOLD 2026-12-25 04:05:06.789012");
        assertThat(lines()).containsExactly(
                "DEPOSIT:d-1 1 0 IDR AVAILABLE -1000000",
                "DEPOSIT:d-1 2 7 IDR AVAILABLE 1000000",
                "HOLD:2 1 7 IDR AVAILABLE -910000",
                "HOLD:2 2 7 IDR HELD 910000");
        assertThat(balances()).containsExactly(
                "0 IDR -1000000 0",
                "7 IDR 90000 910000");
    }

    /** Two holds and the trade between Alice and Bob, posted at once. */
    @Test
    void should_add_up_changes_when_one_account_is_in_many_postings() {
        OrderTerms sell = new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100);
        OrderTerms buy = buy(ALICE, 9_100, 100);

        post(deposit("d-1", ALICE, "IDR", 1_000_000),
                deposit("d-2", BOB, "ALFA", 100),
                Postings.hold(1, sell),
                Postings.hold(2, buy),
                Postings.trade(new Trade(0, 2, 1, "ALFA", 1, 2, 9_000, 100), buy, sell));

        assertThat(lines()).hasSize(13);
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0",
                "0 IDR -1000000 0",
                "7 ALFA 100 0",
                "7 IDR 100000 0",
                "8 ALFA 0 0",
                "8 IDR 900000 0");
    }

    /** Alice gets 909,999 rupiah in the same call, and the balance of EXTERNAL is fine. */
    @ParameterizedTest
    @MethodSource("postingsThatNeedMore")
    void should_write_nothing_when_balance_is_too_low(Posting tooMuch) {
        assertThatThrownBy(() -> post(deposit("d-1", ALICE, "IDR", 909_999), tooMuch))
                .isInstanceOf(InsufficientFundsException.class)
                .hasMessage("Not enough available cash or shares");

        assertNothingIsStored();
    }

    static Stream<Named<Posting>> postingsThatNeedMore() {
        return Stream.of(
                Named.of("one rupiah is missing", Postings.hold(1, buy(ALICE, 9_100, 100))),
                Named.of("nothing is held", Postings.release(1, buy(ALICE, 9_100, 100), 1)));
    }

    /** Only the two changes of Alice do not fit together. Without the check, the sum would wrap around to -2. */
    @ParameterizedTest
    @EnumSource(Bucket.class)
    void should_refuse_when_changes_do_not_fit_in_a_long(Bucket bucket) {
        Posting first = new Posting(PostingKind.TRADE, "TRADE:0:1:1", List.of(
                new PostingLine(ALICE, "IDR", bucket, Long.MAX_VALUE),
                new PostingLine(0, "IDR", Bucket.AVAILABLE, -Long.MAX_VALUE)));
        Posting second = new Posting(PostingKind.TRADE, "TRADE:0:1:2", List.of(
                new PostingLine(ALICE, "IDR", bucket, Long.MAX_VALUE),
                new PostingLine(BOB, "IDR", Bucket.AVAILABLE, -Long.MAX_VALUE)));

        assertThatThrownBy(() -> post(first, second)).isInstanceOf(ArithmeticException.class);

        assertNothingIsStored();
    }

    @Test
    void should_refuse_when_reference_was_posted_before() {
        post(deposit("d-1", ALICE, "IDR", 1_000_000));

        assertThatThrownBy(() -> post(deposit("d-2", BOB, "IDR", 500), deposit("d-1", ALICE, "IDR", 1_000_000)))
                .isInstanceOf(DuplicateKeyException.class)
                .hasMessageContaining("ledger_txn_pkey");

        assertThat(transactions()).containsExactly("DEPOSIT:d-1 DEPOSIT 2026-12-25 04:05:06.789012");
        assertThat(lines()).hasSize(2);
        assertThat(balances()).containsExactly(
                "0 IDR -1000000 0",
                "7 IDR 1000000 0");
    }

    @Test
    void should_refuse_when_no_transaction_is_active() {
        assertThatThrownBy(() -> ledger.post(List.of(deposit("d-1", ALICE, "IDR", 1_000_000)), AT))
                .isInstanceOf(IllegalTransactionStateException.class);

        assertNothingIsStored();
    }

    /**
     * One thread posts from the first account to the last one, the other thread from the last to the first.
     * They meet twice: while the balance rows are created, and when the rows exist.
     */
    @Test
    void should_not_deadlock_when_two_threads_post_crossing_accounts() {
        fillBalances();
        for (long round = 1; round <= ROUNDS; round++) {
            List<Long> accounts = LongStream.range(100 * round, 100 * round + 20).boxed().toList();
            List<Long> crossing = accounts.stream().sorted(Comparator.reverseOrder()).toList();

            postTogether(List.of(
                    accounts.stream().map(account -> deposit("a-" + account, account, "IDR", 100)).toList(),
                    crossing.stream().map(account -> deposit("b-" + account, account, "IDR", 100)).toList()));
            postTogether(List.of(
                    accounts.stream().map(account -> Postings.hold(account, buy(account, 10, 4))).toList(),
                    crossing.stream().map(account -> Postings.hold(100_000 + account, buy(account, 10, 4))).toList()));
        }

        assertThat(jdbc.queryForList("""
                SELECT concat_ws(' ', available, held) FROM balance WHERE account_id BETWEEN 100 AND 9999
                """, String.class)).hasSize(1_000).containsOnly("120 80");
    }

    @Test
    void should_lose_no_change_when_eight_threads_post_to_one_account() {
        post(deposit("d-1", ALICE, "IDR", 1_000_000));

        for (int round = 0; round < ROUNDS; round++) {
            postTogether(LongStream.rangeClosed(8L * round + 1, 8L * round + 8)
                    .mapToObj(orderId -> List.of(Postings.hold(orderId, buy(ALICE, 100, 10))))
                    .toList());
        }

        assertThat(transactions()).hasSize(401);
        assertThat(balances()).containsExactly(
                "0 IDR -1000000 0",
                "7 IDR 600000 400000");
    }

    /**
     * PostgreSQL reads a small table from the start to the end, so both threads would lock its rows in the same order
     * by luck. In a large table it looks up one account after the other.
     */
    private void fillBalances() {
        jdbc.update("INSERT INTO account (id, created_at) SELECT id, now() FROM generate_series(100, 30000) id");
        jdbc.update("INSERT INTO balance (account_id, asset) SELECT id, 'IDR' FROM generate_series(10000, 30000) id");
    }

    /** Starts one thread for each list at the same moment. Each thread posts its list in its own transaction. */
    private void postTogether(List<List<Posting>> batches) {
        CyclicBarrier start = new CyclicBarrier(batches.size());
        List<Future<Object>> posts = batches.stream()
                .map(batch -> threads.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    post(batch.toArray(Posting[]::new));
                    return null;
                }))
                .toList();
        assertThat(posts).allSatisfy(post -> assertThat(post).succeedsWithin(Duration.ofSeconds(10)));
    }

    private void post(Posting... postings) {
        transaction.executeWithoutResult(status -> ledger.post(List.of(postings), AT));
    }

    private static Posting deposit(String depositId, long accountId, String asset, long amount) {
        return Postings.deposit(new Deposit(depositId, accountId, asset, amount));
    }

    private static OrderTerms buy(long accountId, long limitPrice, long quantity) {
        return new OrderTerms(accountId, "ALFA", Side.BUY, limitPrice, quantity);
    }

    private void assertNothingIsStored() {
        assertThat(transactions()).isEmpty();
        assertThat(lines()).isEmpty();
        assertThat(balances()).isEmpty();
    }

    private List<String> transactions() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', ref, kind, created_at AT TIME ZONE 'UTC') FROM ledger_txn ORDER BY ref
                """, String.class);
    }

    private List<String> lines() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', txn_ref, line_no, account_id, asset, bucket, amount)
                FROM ledger_entry ORDER BY txn_ref, line_no
                """, String.class);
    }

    private List<String> balances() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', account_id, asset, available, held) FROM balance ORDER BY account_id, asset
                """, String.class);
    }
}
