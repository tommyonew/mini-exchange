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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * The steps of the tests that need the running listener. Each test starts it itself, and it stops after the test.
 * Otherwise it would read the messages of the next test class. ALFA belongs to partition 0.
 */
abstract class ConsumerIntegrationTest extends IntegrationTest {

    static final long ALICE = 7;
    static final long BOB = 8;

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    private static final OrderCommand UNKNOWN_ORDER =
            new OrderCommand.Place("PLACE:0", 0, new OrderTerms(BOB, "ALFA", Side.SELL, 9_000, 100));

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    RelayOutboxUseCase relay;

    @Autowired
    TestRestTemplate http;

    /** What happens at the last statement of the engine transaction in partition 0. A test can put an error here. */
    volatile Answer<?> lastStep = InvocationOnMock::callRealMethod;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    @Autowired
    private ApplicationContext service;

    @Autowired
    private ConsumerFactory<?, ?> consumers;

    @Autowired
    private RunEngineUseCase runEngine;

    @Autowired
    private ExchangeSteps steps;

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

    /** A test can end while the consumers are away. They must run first, or else the stop does nothing. */
    @AfterEach
    void stopListener() {
        listener().start();
        listener().stop();
    }

    void startListener() {
        listener().start();
        awaitAllPartitions();
    }

    void awaitAllPartitions() {
        awaitAllPartitions(listener());
    }

    static void awaitAllPartitions(ConcurrentMessageListenerContainer<?, ?> listener) {
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(listener.getContainers())
                .as("each thread has one partition").hasSize(4)
                .allSatisfy(thread -> assertThat(thread.getAssignedPartitions()).hasSize(1)));
    }

    ConcurrentMessageListenerContainer<?, ?> listener() {
        return listenerOf(service);
    }

    static ConcurrentMessageListenerContainer<?, ?> listenerOf(ApplicationContext service) {
        return (ConcurrentMessageListenerContainer<?, ?>) service.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainers().iterator().next();
    }

    void shutOut(String name) {
        shutOut(name, listener());
    }

    /**
     * Another consumer joins the group with the name of one of ours and leaves again. Kafka refuses ours at its next
     * heartbeat. Returns when all four have stopped. Then the listener has forgotten them.
     */
    void shutOut(String name, ConcurrentMessageListenerContainer<?, ?> listener) {
        List<?> four = listener.getContainers();
        join(name).close();
        await().atMost(HANG_LIMIT).until(() -> !listener.getContainers().equals(four));
    }

    KafkaConsumer<String, String> join(String name) {
        Map<String, Object> settings = new HashMap<>(consumers.getConfigurationProperties());
        settings.put("group.instance.id", name);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(settings);
        consumer.subscribe(List.of("order-command"));
        try {
            await().atMost(HANG_LIMIT).pollInSameThread().until(() -> {
                consumer.poll(Duration.ofMillis(100));
                return !consumer.assignment().isEmpty();
            });
        } catch (ConditionTimeoutException e) {
            consumer.close();
            throw e;
        }
        return consumer;
    }

    void assertThatTheHealthCheckSays(HttpStatus code, String status) {
        ResponseEntity<JsonNode> reply = http.getForEntity("/actuator/health", JsonNode.class);
        assertThat(reply.getStatusCode()).isEqualTo(code);
        assertThat(reply.getBody().at("/status").asText()).isEqualTo(status);
    }

    static void awaitEnd(CountDownLatch end) {
        try {
            end.await(HANG_LIMIT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    long place(long accountId, String symbol, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, symbol, side, limitPrice, quantity))
                .order().orderId();
    }

    void cancel(long orderId) {
        steps.requestCancel(orderId);
    }

    double commands(String result) {
        return metric("exchange.commands?tag=result:" + result);
    }

    /** Read in the same way as the drills and the load test read it. */
    double metric(String name) {
        ResponseEntity<JsonNode> metric = http.getForEntity("/actuator/metrics/" + name, JsonNode.class);
        assertThat(metric.getStatusCode()).isEqualTo(HttpStatus.OK);
        return metric.getBody().at("/measurements/0/value").asDouble();
    }

    void awaitBatchesOfPartition0(int count) {
        await().atMost(HANG_LIMIT)
                .untilAsserted(() -> verify(partitions, atLeast(count)).advanceSequence(eq(0), anyLong()));
    }

    void awaitThatPartition0IsRead() {
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(messagesToDeliver()).isZero());
    }

    /** Asks Kafka what partition 0 still has for the engine: every message after the last acknowledged one. */
    long messagesToDeliver() throws ExecutionException, InterruptedException {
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

    List<String> orders() {
        return rows("id, status, filled_quantity, engine_seq", "orders ORDER BY id");
    }

    List<String> processedEvents() {
        return rows("event_id, partition_id, seq", "processed_event ORDER BY partition_id, seq");
    }

    List<String> trades() {
        return rows("seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity",
                "trade ORDER BY seq, fill_no");
    }

    List<String> balances() {
        return rows("account_id, asset, available, held", "balance ORDER BY account_id, asset");
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
