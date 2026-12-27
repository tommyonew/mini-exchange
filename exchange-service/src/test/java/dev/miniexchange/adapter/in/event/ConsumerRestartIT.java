package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.listener.BatchInterceptor;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext.HierarchyMode;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestContextManager;
import org.springframework.test.context.TestPropertySource;

/** Section 5.5, "When Kafka shuts out a consumer", with the real Kafka. The first consumer reads partition 0. */
class ConsumerRestartIT extends ConsumerIntegrationTest {

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @AfterEach
    void removeTheError() {
        failInTheConsumer(null);
    }

    /** Nobody else took partition 0, so the engine and its book are still right when the consumers are back. */
    @Test
    void should_trade_with_the_old_engine_when_a_consumer_was_shut_out_between_the_orders() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        relay.execute();
        awaitThatPartition0IsRead();
        long epoch = epochOfPartition0();

        shutOut("exchange-1-0");
        long during = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitAllPartitions();
        long after = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(epochOfPartition0() - epoch).as("claims").isZero();
        assertThat(orders()).containsExactly(sell + " PARTIALLY_FILLED 50 1", during + " FILLED 40 2",
                after + " FILLED 10 3");
        assertThat(trades()).containsExactly("2 1 ALFA " + sell + " " + during + " 9000 40",
                "3 1 ALFA " + sell + " " + after + " 9000 10");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 50 0", "7 IDR 550000 0",
                "8 ALFA 0 50", "8 IDR 450000 0");
    }

    /** The old book of this service does not know the better price. No constraint of the database would notice that. */
    @Test
    void should_trade_with_a_new_engine_when_another_service_had_the_partition_meanwhile() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 60);
        relay.execute();
        awaitThatPartition0IsRead();
        long epoch = epochOfPartition0();

        shutOut("exchange-1-0");
        long during = place(BOB, "ALFA", Side.SELL, 8_900, 40);
        OrderTerms terms = new OrderTerms(BOB, "ALFA", Side.SELL, 8_900, 40);
        new RunEngineService(claimPartition, settleBatch, clock)
                .execute(0, List.of(new OrderCommand.Place("PLACE:" + during, during, terms)));
        relay.execute();
        awaitAllPartitions();
        long after = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(epochOfPartition0() - epoch).as("claims, one by each service").isEqualTo(2);
        assertThat(orders()).containsExactly(sell + " OPEN 0 1", during + " FILLED 40 2", after + " FILLED 40 3");
        assertThat(trades()).containsExactly("3 1 ALFA " + during + " " + after + " 8900 40");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 40 0", "7 IDR 644000 0",
                "8 ALFA 0 60", "8 IDR 356000 0");
    }

    @Test
    void should_process_orders_when_kafka_shuts_out_a_second_consumer_later() {
        startListener();
        shutOut("exchange-1-2");
        awaitAllPartitions();
        long first = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitThatPartition0IsRead();

        shutOut("exchange-1-0");
        awaitAllPartitions();
        long second = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(orders()).containsExactly(first + " OPEN 0 1", second + " OPEN 0 2");
    }

    /**
     * The first consumer is in the second attempt of its batch when the listener stops. It then gives the offset back,
     * and Kafka refuses that. The batch has committed, so it comes again as a duplicate.
     */
    @Test
    void should_process_orders_when_kafka_shuts_out_two_and_one_of_them_tries_a_batch_again() {
        CountDownLatch endOfTheBatch = new CountDownLatch(1);
        lastStep = call -> {
            lastStep = secondCall -> {
                awaitEnd(endOfTheBatch);
                return secondCall.callRealMethod();
            };
            throw new IllegalStateException("planted");
        };
        startListener();
        long first = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitBatchesOfPartition0(2);
        try {
            join("exchange-1-0").close();
            join("exchange-1-1").close();
            await().atMost(HANG_LIMIT).until(() -> !listener().isRunning());
        } finally {
            endOfTheBatch.countDown();
        }

        awaitAllPartitions();
        long second = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(orders()).containsExactly(first + " OPEN 0 1", second + " OPEN 0 2");
    }

    /**
     * The consumer hears of it between two attempts of its batch. There, Spring Kafka logs the error and goes on. The
     * Kafka client would then join again with a second heartbeat thread, and a later stop could hang for ever.
     */
    @Test
    void should_process_orders_when_kafka_shuts_out_a_consumer_whose_batch_fails() {
        lastStep = call -> {
            throw new IllegalStateException("planted");
        };
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitBatchesOfPartition0(1);

        shutOut("exchange-1-0");
        lastStep = InvocationOnMock::callRealMethod;
        awaitAllPartitions();
        awaitThatPartition0IsRead();

        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** Two services with the same name shut each other out for ever. One thread each time would fill the memory. */
    @Test
    void should_leave_no_thread_behind_when_kafka_has_shut_out_a_consumer() {
        startListener();
        long threads = heartbeatThreads();

        shutOut("exchange-1-1");
        awaitAllPartitions();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(heartbeatThreads()).isEqualTo(threads));
    }

    @Test
    void should_stay_stopped_when_somebody_asked_for_the_stop() {
        startListener();

        listener().stop();

        assertThatItStaysStopped(listener());
    }

    /** The order is not lost. It waits in Kafka until somebody starts the service again. */
    @Test
    void should_stay_stopped_when_a_consumer_has_an_error_of_the_jvm() throws Exception {
        AtomicInteger deliveries = new AtomicInteger();
        failInTheConsumer((batch, consumer) -> {
            deliveries.incrementAndGet();
            throw new OutOfMemoryError("planted");
        });
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        await().atMost(HANG_LIMIT).until(() -> !listener().isRunning());

        assertThatItStaysStopped(listener());
        assertThat(deliveries).as("each new start would deliver the order again").hasValue(1);
        assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
        assertThat(messagesToDeliver()).isEqualTo(1);

        removeTheError();
        startListener();
        awaitThatPartition0IsRead();
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** The second service has its own connections and its own names in the group. The first one must not notice. */
    @Test
    void should_stay_stopped_when_a_second_service_closes_while_its_consumers_are_away() throws Exception {
        TestContext second = new TestContextManager(SecondService.class).getTestContext();
        ConcurrentMessageListenerContainer<?, ?> itsListener = listenerOf(second.getApplicationContext());
        try {
            itsListener.start();
            awaitAllPartitions(itsListener);
            shutOut("exchange-2-0", itsListener);
            assertThatTheHealthCheckSays(HttpStatus.OK, "UP");
        } finally {
            second.markApplicationContextDirty(HierarchyMode.EXHAUSTIVE);
        }

        assertThatItStaysStopped(itsListener);
        assertThatItStaysStopped(listener());
    }

    /** Three times as long as the wait before a planned start. */
    private static void assertThatItStaysStopped(ConcurrentMessageListenerContainer<?, ?> listener) {
        await().during(Duration.ofSeconds(3)).atMost(HANG_LIMIT).until(() -> !listener.isRunning());
    }

    /** OrderCommandConsumer turns each error into an exception. So this one comes just before it. */
    @SuppressWarnings("unchecked")
    private void failInTheConsumer(BatchInterceptor<Object, Object> failure) {
        ((ConcurrentMessageListenerContainer<Object, Object>) listener()).setBatchInterceptor(failure);
    }

    private static long heartbeatThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("kafka-coordinator-heartbeat-thread")).count();
    }

    private long epochOfPartition0() {
        return jdbc.queryForObject("SELECT epoch FROM engine_partition WHERE partition_id = 0", Long.class);
    }

    @TestPropertySource(properties = "EXCHANGE_INSTANCE=exchange-2")
    static class SecondService extends IntegrationTest {
    }
}
