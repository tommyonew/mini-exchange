package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.JsonNode;
import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * The way of a command from Kafka into the engine, section 5.3. ALFA belongs to partition 0. Each test starts the
 * listener itself, and the listener stops after it. Otherwise it would read the messages of the next test class.
 */
class OrderCommandConsumerIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final OrderCommand UNKNOWN_ORDER =
            new OrderCommand.Place("PLACE:0", 0, new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100));

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    @Autowired
    private TestRestTemplate http;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Autowired
    private RelayOutboxUseCase relay;

    @Autowired
    private RunEngineUseCase runEngine;

    @Autowired
    private ExchangeSteps steps;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    /** What happens at the last statement of TX-2 in partition 0. A test can put an error here. */
    private volatile Answer<?> lastStep = InvocationOnMock::callRealMethod;

    /** An engine of an earlier test would be refused once. A batch that fails leaves no engine behind. */
    @BeforeEach
    void startWithoutAnEngine() {
        IntStream.range(0, 4).forEach(partition ->
                assertThatThrownBy(() -> runEngine.execute(partition, List.of(UNKNOWN_ORDER))));
        await().atMost(HANG_LIMIT).ignoreExceptions().until(() -> kafka.partitionsFor("order-command").size() == 4);
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
        doAnswer(call -> lastStep.answer(call)).when(partitions).advanceSequence(eq(0), anyLong());
    }

    @AfterEach
    void stopListener() {
        listener().stop();
    }

    @Test
    void should_process_command_when_it_arrives() {
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);

        relay.execute();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(orders()).containsExactly(orderId + " OPEN 0 1"));
        assertThat(processedEvents()).containsExactly("PLACE:" + orderId + " 0 1");
    }

    /** All balances of section 3.5. */
    @Test
    void should_settle_the_worked_example_when_orders_come_over_kafka() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        long buy = place(ALICE, "ALFA", Side.BUY, 9_100, 100);

        relay.execute();

        await().atMost(HANG_LIMIT).untilAsserted(() ->
                assertThat(orders()).containsExactly(sell + " FILLED 100 1", buy + " FILLED 100 2"));
        assertThat(rows("seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity", "trade"))
                .containsExactly("2 1 ALFA " + sell + " " + buy + " 9000 100");
        assertThat(rows("account_id, asset, available, held", "balance ORDER BY account_id, asset")).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 100 0", "7 IDR 100000 0",
                "8 ALFA 0 0", "8 IDR 900000 0");
    }

    /** The second start stands for a service that comes back after a stop. */
    @Test
    void should_acknowledge_only_after_commit() throws Exception {
        List<Long> waitingDuringTheBatch = new CopyOnWriteArrayList<>();
        lastStep = call -> {
            waitingDuringTheBatch.add(messagesToDeliver());
            throw new IllegalStateException("planted");
        };
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        await().atMost(HANG_LIMIT).until(() -> waitingDuringTheBatch.size() > 1);

        listener().stop();

        assertThat(waitingDuringTheBatch).containsOnly(1L);
        assertThat(messagesToDeliver()).isEqualTo(1);
        assertThat(orders()).containsExactly(orderId + " ACCEPTED 0");

        lastStep = InvocationOnMock::callRealMethod;
        startListener();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(messagesToDeliver()).isZero());
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** Spring Kafka would skip the batch after the first error (trap T20). The second one would end its thread. */
    @ParameterizedTest
    @MethodSource("errors")
    void should_try_same_batch_again_when_engine_fails(Throwable error) {
        lastStep = call -> {
            throw error;
        };
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitBatchesOfPartition0(3);
        assertThat(processedEvents()).isEmpty();

        lastStep = InvocationOnMock::callRealMethod;

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(messagesToDeliver()).isZero());
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
        assertThat(processedEvents()).containsExactly("PLACE:" + orderId + " 0 1");
    }

    /** The relay sends the sell and the buy again, as after a crash at K3. */
    @Test
    void should_apply_once_when_message_comes_twice() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        long buy = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        double processed = commands("processed");
        double duplicates = commands("duplicate");
        relay.execute();
        jdbc.update("UPDATE outbox SET published_at = NULL");
        relay.execute();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(messagesToDeliver()).isZero());

        assertThat(commands("processed") - processed).isEqualTo(2);
        assertThat(commands("duplicate") - duplicates).isEqualTo(2);
        assertThat(orders()).containsExactly(sell + " PARTIALLY_FILLED 40 1", buy + " FILLED 40 2");
        assertThat(processedEvents()).containsExactly("PLACE:" + sell + " 0 1", "PLACE:" + buy + " 0 2");
        assertThat(rows("seq, quantity", "trade")).containsExactly("2 40");
        assertThat(rows("account_id, asset, available, held", "balance WHERE account_id <> 0 ORDER BY 1"))
                .containsExactly("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
    }

    /** The other three orders come when partition 0 already fails. */
    @Test
    void should_keep_other_partitions_running_when_one_fails() {
        lastStep = call -> {
            throw new IllegalStateException("planted");
        };
        startListener();
        long alfa = place(ALICE, "ALFA", Side.BUY, 100, 10);
        relay.execute();
        awaitBatchesOfPartition0(1);

        long gama = place(ALICE, "GAMA", Side.BUY, 100, 10);
        long epsi = place(ALICE, "EPSI", Side.BUY, 100, 10);
        long iota = place(ALICE, "IOTA", Side.BUY, 100, 10);
        relay.execute();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(orders()).containsExactly(
                alfa + " ACCEPTED 0", gama + " OPEN 0 1", epsi + " OPEN 0 1", iota + " OPEN 0 1"));

        lastStep = InvocationOnMock::callRealMethod;
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(orders()).contains(alfa + " OPEN 0 1"));
    }

    /** Read in the same way as the drills and the load test read it. */
    private double commands(String result) {
        ResponseEntity<JsonNode> metric = http.getForEntity(
                "/actuator/metrics/exchange.commands?tag=result:" + result, JsonNode.class);
        assertThat(metric.getStatusCode()).isEqualTo(HttpStatus.OK);
        return metric.getBody().at("/measurements/0/value").asDouble();
    }

    private static Stream<Throwable> errors() {
        return Stream.of(new ClassCastException("planted"), new StackOverflowError("planted"));
    }

    private void awaitBatchesOfPartition0(int count) {
        await().atMost(HANG_LIMIT)
                .untilAsserted(() -> verify(partitions, atLeast(count)).advanceSequence(eq(0), anyLong()));
    }

    /** Asks Kafka what partition 0 still has for the engine: every message after the last acknowledged one. */
    private long messagesToDeliver() throws ExecutionException, InterruptedException {
        TopicPartition partition = new TopicPartition("order-command", 0);
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            OffsetAndMetadata next = admin.listConsumerGroupOffsets("exchange-engine")
                    .partitionsToOffsetAndMetadata().get().getOrDefault(partition, new OffsetAndMetadata(0));
            long first = admin.listOffsets(Map.of(partition, OffsetSpec.earliest()))
                    .partitionResult(partition).get().offset();
            long end = admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                    .partitionResult(partition).get().offset();
            return end - Math.max(next.offset(), first);
        }
    }

    private void startListener() {
        listener().start();
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(listener().getContainers())
                .as("each thread has one partition").hasSize(4)
                .allSatisfy(thread -> assertThat(thread.getAssignedPartitions()).hasSize(1)));
    }

    private ConcurrentMessageListenerContainer<?, ?> listener() {
        return (ConcurrentMessageListenerContainer<?, ?>) listeners.getListenerContainers().iterator().next();
    }

    private long place(long accountId, String symbol, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, symbol, side, limitPrice, quantity))
                .order().orderId();
    }

    private List<String> orders() {
        return rows("id, status, filled_quantity, engine_seq", "orders ORDER BY id");
    }

    private List<String> processedEvents() {
        return rows("event_id, partition_id, seq", "processed_event ORDER BY partition_id, seq");
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
