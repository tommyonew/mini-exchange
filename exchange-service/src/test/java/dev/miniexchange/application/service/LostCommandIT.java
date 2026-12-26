package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** The whole way of a command that got lost: relay, Kafka, sweeper, relay, engine. ALFA belongs to partition 0. */
@Timeout(60)
class LostCommandIT extends IntegrationTest {

    private static final long ALICE = 7;
    private static final long BOB = 8;
    private static final TopicPartition ALFA = new TopicPartition("order-command", 0);

    /** The clock starts at 03:00, and the cut-off is 5 minutes. */
    private static final Instant AFTER_THE_CUT_OFF = Instant.parse("2026-12-25T03:06:00Z");
    private static final Instant AFTER_THE_NEXT_CUT_OFF = Instant.parse("2026-12-25T03:12:00Z");

    @Autowired
    private ReopenPendingUseCase sweeper;

    @Autowired
    private RelayOutboxUseCase relay;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private TransactionTemplate transaction;

    @Autowired
    private ConsumerFactory<String, String> consumers;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    /** Not the bean of Spring, which may still hold an engine of an earlier test. */
    private RunEngineService engine;

    @BeforeEach
    void openAccounts() {
        engine = new RunEngineService(claimPartition, settleBatch, clock);
        steps.deposit(ALICE, "IDR", 1_000_000);
        steps.deposit(BOB, "ALFA", 100);
        await().atMost(Duration.ofSeconds(60)).ignoreExceptions()
                .until(() -> kafka.partitionsFor("order-command").size() == 4);
    }

    /** Failure P3 of section 5.5. The relay alone cannot repair it, because the outbox says that both are sent. */
    @Test
    void should_process_lost_commands_once_when_the_sweeper_opened_them() throws Exception {
        long sell = place(BOB, Side.SELL, 100);
        long buy = place(ALICE, Side.BUY, 40);
        assertThat(relay.execute()).isEqualTo(2);
        loseTheMessages();
        assertThat(relay.execute()).isZero();
        assertThat(commandsInKafka()).isEmpty();
        clock.set(AFTER_THE_CUT_OFF);

        assertThat(sweeper.execute()).isEqualTo(2);
        assertThat(relay.execute()).isEqualTo(2);
        assertThat(engine.execute(0, commandsInKafka())).isEqualTo(new BatchOutcome(2, 1, 0, 0));

        assertThat(rows("id, status, filled_quantity", "orders ORDER BY id"))
                .containsExactly(sell + " PARTIALLY_FILLED 40", buy + " FILLED 40");
        assertThat(rows("event_id, seq", "processed_event ORDER BY seq"))
                .containsExactly("PLACE:" + sell + " 1", "PLACE:" + buy + " 2");
        assertThat(rows("account_id, asset, available, held", "balance WHERE account_id > 0 ORDER BY 1"))
                .containsExactly("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
        clock.set(AFTER_THE_NEXT_CUT_OFF);
        assertThat(sweeper.execute()).isZero();
    }

    /** The table can hold the opened rows in any order, but the relay sends them by their id. */
    @Test
    void should_process_place_before_cancel_when_both_got_lost() throws Exception {
        long sell = place(BOB, Side.SELL, 100);
        steps.requestCancel(sell);
        assertThat(relay.execute()).isEqualTo(2);
        loseTheMessages();
        clock.set(AFTER_THE_CUT_OFF);

        assertThat(sweeper.execute()).isEqualTo(2);
        assertThat(relay.execute()).isEqualTo(2);
        assertThat(engine.execute(0, commandsInKafka())).isEqualTo(new BatchOutcome(2, 0, 0, 0));

        assertThat(rows("id, status, filled_quantity", "orders")).containsExactly(sell + " CANCELLED 0");
        assertThat(rows("available, held", "balance WHERE account_id = 8")).containsExactly("100 0");
    }

    /** Nothing got lost here. The engine was only slower than the cut-off, see trap T4. */
    @Test
    void should_change_nothing_when_the_second_copy_arrives() {
        place(BOB, Side.SELL, 100);
        place(ALICE, Side.BUY, 40);
        assertThat(relay.execute()).isEqualTo(2);
        clock.set(AFTER_THE_CUT_OFF);
        assertThat(sweeper.execute()).isEqualTo(2);
        assertThat(relay.execute()).isEqualTo(2);
        List<OrderCommand> copies = commandsInKafka();
        assertThat(copies).hasSize(4);
        assertThat(copies.subList(2, 4)).isEqualTo(copies.subList(0, 2));
        assertThat(engine.execute(0, copies.subList(0, 2))).isEqualTo(new BatchOutcome(2, 1, 0, 0));
        List<String> stored = everything();

        assertThat(engine.execute(0, copies.subList(2, 4))).isEqualTo(new BatchOutcome(0, 0, 2, 0));

        assertThat(everything()).isEqualTo(stored);
    }

    /** The sweeper cannot see a batch before its commit. So it opens the command, and a second copy goes out. */
    @Test
    void should_process_a_command_once_when_the_sweeper_opens_it_during_its_batch() {
        place(BOB, Side.SELL, 100);
        assertThat(relay.execute()).isEqualTo(1);
        List<OrderCommand> batch = commandsInKafka();
        clock.set(AFTER_THE_CUT_OFF);

        inOpenTransaction(() -> {
            assertThat(engine.execute(0, batch)).isEqualTo(new BatchOutcome(1, 0, 0, 0));
            assertThat(inAnotherThread(sweeper::execute)).isEqualTo(1);
        });

        assertThat(relay.execute()).isEqualTo(1);
        List<String> stored = everything();
        assertThat(commandsInKafka()).hasSize(2);
        assertThat(engine.execute(0, commandsInKafka())).isEqualTo(new BatchOutcome(0, 0, 2, 0));
        assertThat(everything()).isEqualTo(stored);
    }

    /** The relay does not wait for the sweeper and does not see its work yet. The next tick sends the command. */
    @Test
    void should_send_the_command_later_when_the_relay_runs_before_the_sweeper_commits() throws Exception {
        place(BOB, Side.SELL, 100);
        assertThat(relay.execute()).isEqualTo(1);
        loseTheMessages();
        clock.set(AFTER_THE_CUT_OFF);

        inOpenTransaction(() -> {
            assertThat(sweeper.execute()).isEqualTo(1);
            assertThat(inAnotherThread(relay::execute)).isZero();
        });

        assertThat(relay.execute()).isEqualTo(1);
        assertThat(commandsInKafka()).hasSize(1);
    }

    /** The relay has sent the command again, but its mark is not committed. The sweeper still sees an unsent row. */
    @Test
    void should_open_nothing_when_the_sweeper_runs_before_the_relay_commits() throws Exception {
        place(BOB, Side.SELL, 100);
        assertThat(relay.execute()).isEqualTo(1);
        loseTheMessages();
        clock.set(AFTER_THE_CUT_OFF);
        assertThat(sweeper.execute()).isEqualTo(1);

        inOpenTransaction(() -> {
            assertThat(relay.execute()).isEqualTo(1);
            assertThat(inAnotherThread(sweeper::execute)).isZero();
        });

        assertThat(sweeper.execute()).isZero();
        assertThat(relay.execute()).isZero();
        assertThat(commandsInKafka()).hasSize(1);
    }

    private long place(long accountId, Side side, long quantity) {
        return steps.placeOrder("order-" + accountId, new OrderTerms(accountId, "ALFA", side, 9_000, quantity))
                .order().orderId();
    }

    private void loseTheMessages() throws Exception {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            long end = admin.listOffsets(Map.of(ALFA, OffsetSpec.latest())).partitionResult(ALFA).get().offset();
            admin.deleteRecords(Map.of(ALFA, RecordsToDelete.beforeOffset(end))).all().get();
        }
    }

    /** Reads the topic from its first message to its end, as the engine would after a start. */
    private List<OrderCommand> commandsInKafka() {
        List<OrderCommand> commands = new ArrayList<>();
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            consumer.assign(List.of(ALFA));
            consumer.seekToBeginning(List.of(ALFA));
            long end = consumer.endOffsets(List.of(ALFA)).get(ALFA);
            while (consumer.position(ALFA) < end) {
                consumer.poll(Duration.ofMillis(100)).forEach(message -> commands.add(codec.read(message.value())));
            }
        }
        return commands;
    }

    /** PostgreSQL would end this transaction after 10 idle seconds, and a slow disk can need longer. */
    private void inOpenTransaction(Runnable steps) {
        transaction.executeWithoutResult(open -> {
            jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = 0");
            steps.run();
        });
    }

    /** Another thread has its own connection, so also its own transaction. */
    private static <T> T inAnotherThread(Supplier<T> step) {
        return CompletableFuture.supplyAsync(step).orTimeout(60, TimeUnit.SECONDS).join();
    }

    private List<String> everything() {
        return Stream.of("outbox", "orders", "processed_event", "trade", "ledger_txn", "ledger_entry", "balance",
                        "engine_partition")
                .flatMap(table -> rows("'" + table + "', t::text", table + " t ORDER BY 1").stream()).toList();
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
