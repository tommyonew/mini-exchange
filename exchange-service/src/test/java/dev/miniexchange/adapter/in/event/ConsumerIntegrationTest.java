package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;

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
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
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

    /** What happens at the last statement of TX-2 in partition 0. A test can put an error here. */
    volatile Answer<?> lastStep = InvocationOnMock::callRealMethod;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    @Autowired
    private ApplicationContext service;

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

    @AfterEach
    void stopListener() {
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

    long place(long accountId, String symbol, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, symbol, side, limitPrice, quantity))
                .order().orderId();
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
