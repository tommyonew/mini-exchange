package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.domain.exception.OrderAlreadyFilledException;
import dev.miniexchange.domain.exception.OrderNotFoundException;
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
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/** Cancels against the real database. The intake only stores the request. The order itself never changes here. */
class CancelOrderIT extends IntegrationTest {

    private static final Instant CANCEL_TIME = Instant.parse("2026-12-25T04:00:00.654321Z");
    private static final Instant LATER = Instant.parse("2026-12-25T05:00:00Z");

    private static final int ROUNDS = 50;
    private static final int THREADS = 20;

    private final ExecutorService threads = Executors.newFixedThreadPool(THREADS);

    @Autowired
    private ExchangeSteps steps;

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    /** The three live states. GAMA belongs to partition 1. */
    @ParameterizedTest
    @CsvSource({"ACCEPTED, 0,", "OPEN, 0, 5", "PARTIALLY_FILLED, 40, 5"})
    void should_store_command_when_order_is_live(OrderStatus status, long filledQuantity, Long engineSeq) {
        long id = placeOrder("GAMA");
        setState(id, status, filledQuantity, engineSeq);
        List<String> stored = everythingButCommands();
        List<String> earlierCommands = commands();
        clock.set(CANCEL_TIME);

        assertThat(steps.requestCancel(id)).isEqualTo(CancelOutcome.STORED);

        assertThat(commands()).hasSize(2).containsAll(earlierCommands)
                .last().isEqualTo("CANCEL:" + id + " " + id + " 1 GAMA {\"eventId\":\"CANCEL:" + id + "\","
                        + "\"eventType\":\"CANCEL_REQUESTED\",\"source\":\"exchange-intake\","
                        + "\"timestamp\":\"2026-12-25T04:00:00.654321Z\",\"version\":1,\"orderId\":" + id + ","
                        + "\"symbol\":\"GAMA\"} 2026-12-25 04:00:00.654321 -");
        assertThat(everythingButCommands()).isEqualTo(stored);
    }

    @ParameterizedTest
    @CsvSource({"BETA, 0", "DELT, 1", "EPSI, 2", "KAPA, 3"})
    void should_store_the_partition_of_the_symbol_when_order_is_live(String symbol, int partitionId) {
        long id = placeOrder(symbol);

        steps.requestCancel(id);

        assertThat(commands()).last().asString()
                .startsWith("CANCEL:" + id + " " + id + " " + partitionId + " " + symbol + " {");
    }

    /** The relay has sent the first request already, or not yet. A repeat must not send it again. */
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "2026-12-25T04:30:00Z")
    void should_store_one_command_when_cancel_repeats(String sentAt) {
        long id = placeOrder("ALFA");
        clock.set(CANCEL_TIME);
        steps.requestCancel(id);
        jdbc.update("UPDATE outbox SET published_at = ?::timestamptz", sentAt);
        List<String> firstCommands = commands();
        List<String> stored = everythingButCommands();
        clock.set(LATER);

        assertThat(steps.requestCancel(id)).isEqualTo(CancelOutcome.STORED);

        assertThat(firstCommands).hasSize(2).last().asString()
                .startsWith("CANCEL:" + id + " ").contains(" 2026-12-25 04:00:00.654321 ");
        assertThat(commands()).isEqualTo(firstCommands);
        assertThat(everythingButCommands()).isEqualTo(stored);
    }

    @Test
    void should_store_one_command_when_twenty_threads_cancel_the_same_order() {
        for (int round = 1; round <= ROUNDS; round++) {
            long id = placeOrder("ALFA");

            assertThat(cancelTogether(id)).as("answers of round %d", round)
                    .hasSize(20)
                    .allSatisfy(answer -> assertThat(answer).succeedsWithin(Duration.ofSeconds(10))
                            .isEqualTo(CancelOutcome.STORED));

            assertThat(commands()).as("commands of round %d", round)
                    .hasSize(2 * round)
                    .filteredOn(command -> command.startsWith("CANCEL:" + id + " ")).hasSize(1);
        }
    }

    /** The engine cancels an order that would trade with its own account, also after a part of it has traded. */
    @ParameterizedTest
    @ValueSource(longs = {0, 40})
    void should_answer_already_cancelled(long filledQuantity) {
        long id = placeOrder("ALFA");
        setState(id, OrderStatus.CANCELLED, filledQuantity, 5L);
        List<String> stored = everything();

        assertThat(steps.requestCancel(id)).isEqualTo(CancelOutcome.ALREADY_CANCELLED);

        assertThat(everything()).isEqualTo(stored);
    }

    @Test
    void should_fail_when_order_is_filled() {
        long id = placeOrder("ALFA");
        setState(id, OrderStatus.FILLED, 100, 5L);
        List<String> stored = everything();

        assertThatThrownBy(() -> steps.requestCancel(id))
                .isInstanceOf(OrderAlreadyFilledException.class)
                .hasMessage("Order " + id + " is already filled");

        assertThat(everything()).isEqualTo(stored);
    }

    /** The database never gives an id twice, so the next id belongs to no order. */
    @Test
    void should_fail_when_order_is_unknown() {
        long unknownId = placeOrder("ALFA") + 1;
        List<String> stored = everything();

        assertThatThrownBy(() -> steps.requestCancel(unknownId))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessage("Order " + unknownId + " does not exist");

        assertThat(everything()).isEqualTo(stored);
    }

    /** Starts all threads at the same moment. */
    private List<Future<CancelOutcome>> cancelTogether(long orderId) {
        CyclicBarrier start = new CyclicBarrier(THREADS);
        return IntStream.range(0, THREADS)
                .mapToObj(thread -> threads.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return steps.requestCancel(orderId);
                }))
                .toList();
    }

    /** Buys 100 shares for 910,000 rupiah. */
    private long placeOrder(String symbol) {
        steps.deposit(7, "IDR", 910_000);
        String clientOrderId = "a-" + jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder(clientOrderId, new OrderTerms(7, symbol, Side.BUY, 9_100, 100)).order().orderId();
    }

    /** Does the work of the engine. */
    private void setState(long orderId, OrderStatus status, long filledQuantity, Long engineSeq) {
        jdbc.update("UPDATE orders SET status = ?, filled_quantity = ?, engine_seq = ? WHERE id = ?",
                status.name(), filledQuantity, engineSeq, orderId);
    }

    private List<String> everything() {
        return Stream.of(everythingButCommands(), commands()).flatMap(List::stream).toList();
    }

    private List<String> everythingButCommands() {
        return Stream.of("orders", "ledger_txn", "ledger_entry", "balance", "trade", "processed_event")
                .flatMap(table -> jdbc.queryForList(
                        "SELECT '" + table + "' || t::text FROM " + table + " t ORDER BY 1", String.class).stream())
                .toList();
    }

    private List<String> commands() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', event_id, order_id, partition_id, message_key, payload,
                                 created_at AT TIME ZONE 'UTC', coalesce(published_at::text, '-'))
                FROM outbox ORDER BY id
                """, String.class);
    }
}
