package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext.HierarchyMode;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestContextManager;
import org.springframework.test.context.TestPropertySource;

/** Section 5.5, "When Kafka shuts out a consumer", with the real Kafka. The first consumer reads partition 0. */
class ConsumerRestartIT extends ConsumerIntegrationTest {

    @Autowired
    private TestRestTemplate http;

    @Autowired
    private ThreadPoolTaskScheduler scheduler;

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

    /** The other service fills the whole sell order. In the old book of this service it is still there. */
    @Test
    void should_trade_with_a_new_engine_when_another_service_had_the_partition_meanwhile() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        relay.execute();
        awaitThatPartition0IsRead();
        long epoch = epochOfPartition0();

        shutOut("exchange-1-0");
        long during = place(ALICE, "ALFA", Side.BUY, 9_100, 100);
        OrderTerms terms = new OrderTerms(ALICE, "ALFA", Side.BUY, 9_100, 100);
        new RunEngineService(claimPartition, settleBatch, clock)
                .execute(0, List.of(new OrderCommand.Place("PLACE:" + during, during, terms)));
        relay.execute();
        awaitAllPartitions();
        long after = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(epochOfPartition0() - epoch).as("claims, one by each service").isEqualTo(2);
        assertThat(orders()).containsExactly(sell + " FILLED 100 1", during + " FILLED 100 2", after + " OPEN 0 3");
        assertThat(trades()).containsExactly("2 1 ALFA " + sell + " " + during + " 9000 100");
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 100 0", "7 IDR 10000 90000",
                "8 ALFA 0 0", "8 IDR 900000 0");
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
        join("exchange-1-0").close();
        join("exchange-1-1").close();
        await().atMost(HANG_LIMIT).until(() -> !listener().isRunning());

        endOfTheBatch.countDown();
        awaitAllPartitions();
        long second = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(orders()).containsExactly(first + " OPEN 0 1", second + " OPEN 0 2");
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
        failInTheConsumer(new OutOfMemoryError("planted"));
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        await().atMost(HANG_LIMIT).until(() -> !listener().isRunning());

        assertThatItStaysStopped(listener());
        assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
        assertThat(messagesToDeliver()).isEqualTo(1);

        failInTheConsumer(null);
        startListener();
        awaitThatPartition0IsRead();
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** The second service has its own connections and its own names in the group. The first one must not notice. */
    @Test
    void should_stay_stopped_when_a_second_service_closes_while_its_consumers_are_away() throws Exception {
        TestContext second = new TestContextManager(SecondService.class).getTestContext();
        ConcurrentMessageListenerContainer<?, ?> itsListener = listenerOf(second.getApplicationContext());
        itsListener.start();
        awaitAllPartitions(itsListener);
        shutOut("exchange-2-0", itsListener);
        assertThatTheHealthCheckSays(HttpStatus.OK, "UP");

        second.markApplicationContextDirty(HierarchyMode.EXHAUSTIVE);

        assertThatItStaysStopped(itsListener);
        assertThatItStaysStopped(listener());
    }

    /** The planned start waits for a thread of the scheduler. So the consumers are away until the test ends this. */
    @Test
    void should_answer_the_health_check_with_503_until_the_consumers_are_back() {
        startListener();
        assertThatTheHealthCheckSays(HttpStatus.OK, "UP");
        CountDownLatch endOfTheWait = new CountDownLatch(1);
        try {
            IntStream.range(0, 3).forEach(thread -> scheduler.execute(() -> awaitEnd(endOfTheWait)));
            shutOut("exchange-1-1");
            assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
        } finally {
            endOfTheWait.countDown();
        }

        awaitAllPartitions();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThatTheHealthCheckSays(HttpStatus.OK, "UP"));
    }

    /** The fifth consumer has the first name in the alphabet. So Kafka gives nothing to the last one of the service. */
    @Test
    void should_say_up_when_kafka_has_no_partition_for_a_consumer_that_is_back() throws Exception {
        startListener();
        try (KafkaConsumer<String, String> fifth = join("a-fifth-consumer")) {
            await().atMost(HANG_LIMIT).pollInSameThread().untilAsserted(() -> {
                fifth.poll(Duration.ofMillis(100));
                assertThat(partitionsOfEachConsumer()).containsExactly(1, 1, 1, 0);
            });
            shutOut("exchange-1-1");

            await().atMost(HANG_LIMIT).untilAsserted(() -> assertThatTheHealthCheckSays(HttpStatus.OK, "UP"));

            assertThat(partitionsOfEachConsumer()).containsExactly(1, 1, 1, 0);
        } finally {
            removeFromTheGroup("a-fifth-consumer");
        }
    }

    private List<Integer> partitionsOfEachConsumer() {
        return listener().getContainers().stream().map(consumer -> consumer.getAssignedPartitions().size()).toList();
    }

    /** Kafka waits 10 seconds for a consumer with a fixed name that has left. The next test needs its partition. */
    private void removeFromTheGroup(String name) throws ExecutionException, InterruptedException {
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            admin.removeMembersFromConsumerGroup("exchange-engine",
                    new RemoveMembersFromConsumerGroupOptions(List.of(new MemberToRemove(name)))).all().get();
        }
    }

    private static void awaitEnd(CountDownLatch end) {
        try {
            end.await(HANG_LIMIT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void assertThatTheHealthCheckSays(HttpStatus code, String status) {
        ResponseEntity<JsonNode> reply = http.getForEntity("/actuator/health", JsonNode.class);
        assertThat(reply.getStatusCode()).isEqualTo(code);
        assertThat(reply.getBody().at("/status").asText()).isEqualTo(status);
    }

    /** Three times as long as the wait before a planned start. */
    private static void assertThatItStaysStopped(ConcurrentMessageListenerContainer<?, ?> listener) {
        await().during(Duration.ofSeconds(3)).atMost(HANG_LIMIT).until(() -> !listener.isRunning());
    }

    /** OrderCommandConsumer turns each error into an exception. So this one comes just before it. */
    @SuppressWarnings("unchecked")
    private void failInTheConsumer(Error error) {
        ((ConcurrentMessageListenerContainer<Object, Object>) listener()).setBatchInterceptor((batch, consumer) -> {
            if (error != null) {
                throw error;
            }
            return batch;
        });
    }

    private long epochOfPartition0() {
        return jdbc.queryForObject("SELECT epoch FROM engine_partition WHERE partition_id = 0", Long.class);
    }

    @TestPropertySource(properties = "EXCHANGE_INSTANCE=exchange-2")
    static class SecondService extends IntegrationTest {
    }
}
