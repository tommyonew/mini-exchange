package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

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
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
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
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private RelayOutboxUseCase relay;

    @Autowired
    private RunEngineUseCase runEngine;

    @Autowired
    private ExchangeSteps steps;

    @MockitoSpyBean
    private EnginePartitionPort partitions;

    /** An engine of an earlier test would be refused once. A batch that fails leaves no engine behind. */
    @BeforeEach
    void startWithoutAnEngine() {
        IntStream.range(0, 4).forEach(partition ->
                assertThatThrownBy(() -> runEngine.execute(partition, List.of(UNKNOWN_ORDER))));
        await().atMost(HANG_LIMIT).ignoreExceptions().until(() -> kafka.partitionsFor("order-command").size() == 4);
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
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
