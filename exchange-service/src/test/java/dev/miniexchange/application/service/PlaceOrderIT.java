package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import dev.miniexchange.domain.exception.ClientOrderIdReusedException;
import dev.miniexchange.domain.exception.InsufficientFundsException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/** New orders against the real database. Bob sells 100 at 9,000, and Alice buys 100 at 9,100. */
class PlaceOrderIT extends IntegrationTest {

    /** Needs 910,000 rupiah. */
    private static final OrderTerms BUY = new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100);

    private static final Instant LATER = Instant.parse("2026-12-25T04:00:00Z");

    private static final int ROUNDS = 50;
    private static final int THREADS = 20;

    private final ExecutorService threads = Executors.newFixedThreadPool(THREADS);

    @Autowired
    private ExchangeSteps steps;

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    @Test
    void should_store_order_hold_and_command_when_new() {
        steps.deposit(7, "IDR", 1_000_000);

        PlaceOrderResult result = steps.placeOrder("a-1", BUY);

        long id = result.order().orderId();
        assertThat(result).isEqualTo(new PlaceOrderResult(new OrderView(id, "a-1", BUY, 0, OrderStatus.ACCEPTED,
                Instant.parse("2026-12-25T03:00:00.123456Z"), null), true));
        assertThat(orders()).containsExactly(
                id + " 7 a-1 ALFA BUY 9100 100 0 ACCEPTED - 2026-12-25 03:00:00.123456 -");
        assertThat(holds()).containsExactly(
                "HOLD:" + id + " HOLD 2026-12-25 03:00:00.123456 1 7 IDR AVAILABLE -910000",
                "HOLD:" + id + " HOLD 2026-12-25 03:00:00.123456 2 7 IDR HELD 910000");
        assertThat(balances()).containsExactly("0 IDR -1000000 0", "7 IDR 90000 910000");
        assertThat(commands()).containsExactly("PLACE:" + id + " " + id + " 0 ALFA {\"eventId\":\"PLACE:" + id + "\","
                + "\"eventType\":\"ORDER_PLACED\",\"source\":\"exchange-intake\","
                + "\"timestamp\":\"2026-12-25T03:00:00.123456Z\",\"version\":1,\"orderId\":" + id + ","
                + "\"symbol\":\"ALFA\",\"accountId\":7,\"side\":\"BUY\",\"limitPrice\":9100,\"quantity\":100}"
                + " 2026-12-25 03:00:00.123456 -");
    }

    /** GAMA belongs to partition 1. */
    @Test
    void should_hold_shares_when_order_is_a_sell() {
        steps.deposit(8, "GAMA", 250);

        long id = steps.placeOrder("b-1", new OrderTerms(8, "GAMA", Side.SELL, 9_000, 100)).order().orderId();

        assertThat(orders()).containsExactly(
                id + " 8 b-1 GAMA SELL 9000 100 0 ACCEPTED - 2026-12-25 03:00:00.123456 -");
        assertThat(balances()).containsExactly("0 GAMA -250 0", "8 GAMA 150 100");
        assertThat(commands()).singleElement().asString()
                .startsWith("PLACE:" + id + " " + id + " 1 GAMA {")
                .contains("\"side\":\"SELL\"");
    }

    /**
     * Another account has an order with the same id and the same terms, and it must not be the answer. The engine has
     * traded a part since then, so the answer must come from the database.
     */
    @Test
    void should_return_stored_order_when_same_request_repeats() {
        steps.deposit(8, "IDR", 1_000_000);
        steps.placeOrder("a-1", new OrderTerms(8, "ALFA", Side.BUY, 9_100, 100));
        steps.deposit(7, "IDR", 1_000_000);
        long id = steps.placeOrder("a-1", BUY).order().orderId();
        jdbc.update("""
                UPDATE orders SET status = 'PARTIALLY_FILLED', filled_quantity = 40, engine_seq = 5,
                                  processed_at = '2026-12-25T03:00:01.654321Z' WHERE id = ?
                """, id);
        List<String> stored = everything();
        clock.set(LATER);

        PlaceOrderResult repeated = steps.placeOrder("a-1", BUY);

        assertThat(repeated).isEqualTo(new PlaceOrderResult(new OrderView(id, "a-1", BUY, 40,
                OrderStatus.PARTIALLY_FILLED, Instant.parse("2026-12-25T03:00:00.123456Z"),
                Instant.parse("2026-12-25T03:00:01.654321Z")), false));
        assertThat(everything()).isEqualTo(stored);
    }

    @ParameterizedTest
    @CsvSource({"BETA, BUY, 9100, 100", "ALFA, SELL, 9100, 100", "ALFA, BUY, 9101, 100", "ALFA, BUY, 9100, 99"})
    void should_fail_when_client_order_id_has_other_terms(String symbol, Side side, long limitPrice, long quantity) {
        steps.deposit(7, "IDR", 5_000_000);
        steps.deposit(7, "ALFA", 500);
        steps.placeOrder("a-1", BUY);
        List<String> stored = everything();
        clock.set(LATER);

        assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, symbol, side, limitPrice, quantity)))
                .isInstanceOf(ClientOrderIdReusedException.class)
                .hasMessageContaining("a-1");

        assertThat(everything()).isEqualTo(stored);
    }

    /** The buy misses one rupiah. The sell has no balance row, and the one that the ledger makes for it must go too. */
    @ParameterizedTest
    @EnumSource(Side.class)
    void should_store_nothing_when_funds_are_too_low(Side side) {
        steps.deposit(7, "IDR", 909_999);

        assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, "ALFA", side, 9_100, 100)))
                .isInstanceOf(InsufficientFundsException.class);

        assertOnlyTheDepositIsStored("0 IDR -909999 0", "7 IDR 909999 0");
    }

    @Test
    void should_accept_same_id_later_when_funds_arrived() {
        steps.deposit(7, "IDR", 909_999);
        assertThatThrownBy(() -> steps.placeOrder("a-1", BUY)).isInstanceOf(InsufficientFundsException.class);
        steps.deposit(7, "IDR", 1);

        PlaceOrderResult result = steps.placeOrder("a-1", BUY);

        assertThat(result.created()).isTrue();
        assertThat(orders()).hasSize(1);
        assertThat(holds()).hasSize(2);
        assertThat(balances()).containsExactly("0 IDR -910000 0", "7 IDR 0 910000");
        assertThat(commands()).hasSize(1);
    }

    /** Account 8 exists and account 7 does not. */
    @Test
    void should_fail_when_account_is_unknown() {
        steps.deposit(8, "IDR", 1_000_000);

        assertThatThrownBy(() -> steps.placeOrder("a-1", BUY))
                .isInstanceOf(AccountNotFoundException.class)
                .hasMessageContaining("7");

        assertOnlyTheDepositIsStored("0 IDR -1000000 0", "8 IDR 1000000 0");
    }

    @ParameterizedTest
    @ValueSource(strings = {"NOPE", "alfa", "IDR", ""})
    void should_fail_when_symbol_is_unknown(String symbol) {
        steps.deposit(7, "IDR", 1_000_000);

        assertThatThrownBy(() -> steps.placeOrder("a-1", new OrderTerms(7, symbol, Side.BUY, 9_100, 100)))
                .isInstanceOf(SymbolNotFoundException.class);

        assertOnlyTheDepositIsStored("0 IDR -1000000 0", "7 IDR 1000000 0");
    }

    /** The account exists, so nothing makes the threads wait for each other before they meet at the order. */
    @Test
    void should_store_one_order_when_twenty_threads_send_the_same_id() throws Exception {
        steps.deposit(7, "IDR", 1_000_000_000);
        for (int round = 1; round <= ROUNDS; round++) {
            String clientOrderId = "a-" + round;

            List<Future<PlaceOrderResult>> answers = sendTogether(thread -> steps.placeOrder(clientOrderId, BUY));

            assertThat(answers).as("answers of round %d", round)
                    .extracting(answer -> answer.get().created())
                    .hasSize(20).containsOnlyOnce(true).contains(false);
            assertThat(answers).as("orders of round %d", round)
                    .extracting(answer -> answer.get().order())
                    .containsOnly(answers.get(0).get().order());
        }

        assertThat(orders()).hasSize(50);
        assertThat(holds()).hasSize(100);
        assertThat(commands()).hasSize(50);
        assertThat(balances()).containsExactly("0 IDR -1000000000 0", "7 IDR 954500000 45500000");
    }

    /** Each order needs 1,000 rupiah and the account has 7,500. So 7 of the 20 orders fit. */
    @Test
    void should_accept_only_what_the_balance_covers_when_twenty_threads_compete() {
        for (int round = 1; round <= ROUNDS; round++) {
            OrderTerms terms = new OrderTerms(100 + round, "ALFA", Side.BUY, 100, 10);
            steps.deposit(100 + round, "IDR", 7_500);

            assertThat(sendTogether(thread -> isAccepted("a-" + thread, terms)))
                    .as("answers of round %d", round)
                    .extracting(Future::get)
                    .hasSize(20)
                    .filteredOn(accepted -> accepted).hasSize(7);
        }

        assertThat(orders()).hasSize(350);
        assertThat(holds()).hasSize(700);
        assertThat(commands()).hasSize(350);
        assertThat(balances()).hasSize(51).contains("0 IDR -375000 0")
                .filteredOn(balance -> balance.endsWith(" IDR 500 7000")).hasSize(50);
    }

    /** Only the expected error is an answer. Any other one fails the test. */
    private boolean isAccepted(String clientOrderId, OrderTerms terms) {
        try {
            return steps.placeOrder(clientOrderId, terms).created();
        } catch (InsufficientFundsException e) {
            return false;
        }
    }

    /** Starts all threads at the same moment and waits until each one has an answer. */
    private <T> List<Future<T>> sendTogether(IntFunction<T> request) {
        CyclicBarrier start = new CyclicBarrier(THREADS);
        List<Future<T>> answers = IntStream.range(0, THREADS)
                .mapToObj(thread -> threads.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return request.apply(thread);
                }))
                .toList();
        assertThat(answers).allSatisfy(answer -> assertThat(answer).succeedsWithin(Duration.ofSeconds(10)));
        return answers;
    }

    private void assertOnlyTheDepositIsStored(String... balances) {
        assertThat(everything()).containsExactly(balances);
    }

    private List<String> everything() {
        return Stream.of(orders(), holds(), balances(), commands()).flatMap(List::stream).toList();
    }

    private List<String> orders() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', id, account_id, client_order_id, symbol, side, limit_price, quantity,
                                 filled_quantity, status, coalesce(engine_seq::text, '-'),
                                 accepted_at AT TIME ZONE 'UTC', coalesce((processed_at AT TIME ZONE 'UTC')::text, '-'))
                FROM orders ORDER BY id
                """, String.class);
    }

    /** Everything in the ledger that is not a deposit. One text for each line. */
    private List<String> holds() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', t.ref, t.kind, t.created_at AT TIME ZONE 'UTC', e.line_no, e.account_id, e.asset,
                                 e.bucket, e.amount)
                FROM ledger_txn t LEFT JOIN ledger_entry e ON e.txn_ref = t.ref
                WHERE t.kind <> 'DEPOSIT' ORDER BY t.ref, e.line_no
                """, String.class);
    }

    private List<String> balances() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', account_id, asset, available, held) FROM balance ORDER BY account_id, asset
                """, String.class);
    }

    private List<String> commands() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', event_id, order_id, partition_id, message_key, payload,
                                 created_at AT TIME ZONE 'UTC', coalesce(published_at::text, '-'))
                FROM outbox ORDER BY id
                """, String.class);
    }
}
