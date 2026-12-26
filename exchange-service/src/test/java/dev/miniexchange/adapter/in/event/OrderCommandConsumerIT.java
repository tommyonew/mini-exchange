package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import dev.miniexchange.domain.order.Side;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/** The way of a command from Kafka into the engine, section 5.3. The engine fails at the last statement of TX-2. */
@ExtendWith(OutputCaptureExtension.class)
class OrderCommandConsumerIT extends ConsumerIntegrationTest {

    @Autowired
    private TestRestTemplate http;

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
        assertThat(trades()).containsExactly("2 1 ALFA " + sell + " " + buy + " 9000 100");
        assertThat(balances()).containsExactly(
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

        awaitThatPartition0IsRead();
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** Spring Kafka would skip the batch after the first error (trap T20). The second one would stop all threads. */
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

        awaitThatPartition0IsRead();
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
        assertThat(processedEvents()).containsExactly("PLACE:" + orderId + " 0 1");
    }

    /**
     * The Kafka client throws an error of its heartbeat out of its next call. Here Spring Kafka makes this call while
     * the first order waits for its second attempt. The second order must not come first.
     */
    @Test
    void should_not_pass_over_the_failed_batch_when_kafka_fails_during_the_wait(CapturedOutput output) {
        lastStep = call -> {
            lastStep = InvocationOnMock::callRealMethod;
            stopTheHeartbeats();
            throw new IllegalStateException("planted");
        };
        startListener();
        long first = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        long second = place(ALICE, "ALFA", Side.BUY, 9_000, 10);
        relay.execute();

        awaitThatPartition0IsRead();

        assertThat(output).as("the wait was broken off").contains("Error handler threw an exception");
        assertThat(orders()).containsExactly(first + " OPEN 0 1", second + " OPEN 0 2");
    }

    private static void stopTheHeartbeats() throws InterruptedException {
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if (thread.getName().equals("kafka-coordinator-heartbeat-thread | exchange-engine")) {
                thread.interrupt();
                thread.join(HANG_LIMIT.toMillis());
            }
        }
    }

    /** Failure P4: another engine has taken partition 0, so the one of this service has an old epoch. */
    @Test
    void should_process_the_refused_batch_when_another_engine_had_the_partition() {
        startListener();
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        relay.execute();
        awaitThatPartition0IsRead();
        jdbc.update("UPDATE engine_partition SET epoch = epoch + 1");
        double errors = metric("exchange.engine.errors");

        long buy = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitThatPartition0IsRead();

        assertThat(metric("exchange.engine.errors") - errors).isEqualTo(1);
        assertThat(orders()).containsExactly(sell + " PARTIALLY_FILLED 40 1", buy + " FILLED 40 2");
    }

    /** Counts the lines of everybody, because Spring Kafka could log the same error once more. */
    @Test
    void should_log_the_error_once_when_the_batch_comes_again(CapturedOutput output) {
        lastStep = call -> {
            throw new IllegalStateException("planted");
        };
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        awaitBatchesOfPartition0(4);
        lastStep = InvocationOnMock::callRealMethod;
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(output).contains("order-command-0 runs again"));

        assertThat(output).containsOnlyOnce("java.lang.IllegalStateException: planted");
        assertThat(output.toString().lines().filter(line -> line.contains(" ERROR "))).singleElement()
                .asString().contains("order-command-0 stands still");
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    private static Stream<Throwable> errors() {
        return Stream.of(new ClassCastException("planted"), new StackOverflowError("planted"));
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

        awaitThatPartition0IsRead();

        assertThat(commands("processed") - processed).isEqualTo(2);
        assertThat(commands("duplicate") - duplicates).isEqualTo(2);
        assertThat(orders()).containsExactly(sell + " PARTIALLY_FILLED 40 1", buy + " FILLED 40 2");
        assertThat(processedEvents()).containsExactly("PLACE:" + sell + " 0 1", "PLACE:" + buy + " 0 2");
        assertThat(trades()).containsExactly("2 1 ALFA " + sell + " " + buy + " 9000 40");
        assertThat(balances()).contains("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
    }

    /** An order waits behind two messages that are no commands. The second one has no value at all. */
    @Test
    void should_skip_and_count_when_message_cannot_be_read() throws Exception {
        startListener();
        double unreadable = commands("unreadable");
        kafka.send("order-command", 0, "ALFA", "no JSON").get(60, TimeUnit.SECONDS);
        kafka.send("order-command", 0, "ALFA", null).get(60, TimeUnit.SECONDS);
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();

        awaitThatPartition0IsRead();

        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
        assertThat(commands("unreadable") - unreadable).isEqualTo(2);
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

    /** Trap T7: a thread that comes back with its old id gets its partition at once, also after a kill. */
    @Test
    void should_give_each_thread_a_fixed_id_and_one_partition_when_listener_starts() throws Exception {
        startListener();

        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            assertThat(admin.describeConsumerGroups(List.of("exchange-engine")).all().get().get("exchange-engine")
                    .members()).extracting(thread -> thread.groupInstanceId().orElse("no id"),
                            thread -> thread.assignment().topicPartitions().size())
                    .containsExactlyInAnyOrder(tuple("exchange-1-0", 1), tuple("exchange-1-1", 1),
                            tuple("exchange-1-2", 1), tuple("exchange-1-3", 1));
        }
    }

    /** Read from the lines that the Kafka client writes when a thread makes its consumer. Values of section 5.4. */
    @Test
    void should_read_one_command_at_a_time_and_be_gone_after_ten_seconds_when_listener_starts(CapturedOutput output) {
        startListener();

        assertThat(output.toString().lines().map(String::strip))
                .filteredOn(line -> line.startsWith("max.poll.records =") || line.startsWith("session.timeout.ms ="))
                .containsOnly("max.poll.records = 1", "session.timeout.ms = 10000");
    }

    private double commands(String result) {
        return metric("exchange.commands?tag=result:" + result);
    }

    /** Read in the same way as the drills and the load test read it. */
    private double metric(String name) {
        ResponseEntity<JsonNode> metric = http.getForEntity("/actuator/metrics/" + name, JsonNode.class);
        assertThat(metric.getStatusCode()).isEqualTo(HttpStatus.OK);
        return metric.getBody().at("/measurements/0/value").asDouble();
    }
}
