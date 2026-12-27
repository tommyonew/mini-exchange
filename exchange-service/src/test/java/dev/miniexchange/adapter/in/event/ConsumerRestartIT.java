package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.ConsumerFactory;

/** Section 5.5, "When Kafka shuts out a consumer", with the real Kafka. The first consumer reads partition 0. */
class ConsumerRestartIT extends ConsumerIntegrationTest {

    @Autowired
    private ConsumerFactory<?, ?> consumers;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    /** A test can end while the consumers are away. They must run, or else the stop of the base class does nothing. */
    @AfterEach
    void runBeforeTheStop() {
        listener().start();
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
     * Another consumer joins the group with the name of one of ours and leaves again. Kafka refuses ours at its next
     * heartbeat. Returns when all four have stopped. Then the listener has forgotten them.
     */
    private void shutOut(String name) {
        List<?> four = listener().getContainers();
        Map<String, Object> settings = new HashMap<>(consumers.getConfigurationProperties());
        settings.put("group.instance.id", name);
        try (KafkaConsumer<String, String> other = new KafkaConsumer<>(settings)) {
            other.subscribe(List.of("order-command"));
            await().atMost(HANG_LIMIT).pollInSameThread().until(() -> {
                other.poll(Duration.ofMillis(100));
                return !other.assignment().isEmpty();
            });
        }
        await().atMost(HANG_LIMIT).until(() -> !listener().getContainers().equals(four));
    }

    private long epochOfPartition0() {
        return jdbc.queryForObject("SELECT epoch FROM engine_partition WHERE partition_id = 0", Long.class);
    }
}
