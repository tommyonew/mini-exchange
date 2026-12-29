package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.support.Acknowledgment;

/** What the consumer does with one batch. Each thread has one partition, so a real one seldom holds two of them. */
@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class OrderCommandConsumerTest {

    private static final OrderCommandCodec CODEC = new OrderCommandCodec();
    private static final BatchOutcome ONE_RESTS = new BatchOutcome(1, 0, 0, 0);

    private static final OrderCommand FIRST = place(12);
    private static final OrderCommand SECOND = place(11);
    private static final OrderCommand THIRD = new OrderCommand.Cancel("CANCEL:12", 12);

    @Mock
    private RunEngineUseCase runEngine;

    @Mock
    private Acknowledgment acknowledgment;

    private final MockClock clock = new MockClock();

    private final MeterRegistry meters = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);

    private OrderCommandConsumer consumer;

    @BeforeEach
    void createConsumer() {
        consumer = new OrderCommandConsumer(runEngine, CODEC, meters);
        lenient().when(runEngine.execute(anyInt(), anyList())).thenReturn(ONE_RESTS);
    }

    /** The order ids do not grow, so only the offsets explain this order. */
    @Test
    void should_run_each_partition_once_with_its_commands_in_offset_order() {
        consumer.settleBatch(batch(messages(3, FIRST, SECOND, THIRD), messages(1, SECOND)), acknowledgment);

        verify(runEngine).execute(3, List.of(FIRST, SECOND, THIRD));
        verify(runEngine).execute(1, List.of(SECOND));
        verifyNoMoreInteractions(runEngine);
    }

    @Test
    void should_acknowledge_once_when_every_partition_is_done() {
        consumer.settleBatch(batch(messages(0, FIRST), messages(2, SECOND)), acknowledgment);

        InOrder steps = inOrder(runEngine, acknowledgment);
        steps.verify(runEngine).execute(0, List.of(FIRST));
        steps.verify(runEngine).execute(2, List.of(SECOND));
        steps.verify(acknowledgment).acknowledge();
        steps.verifyNoMoreInteractions();
    }

    @ParameterizedTest
    @MethodSource("errors")
    void should_finish_the_other_partitions_and_not_acknowledge_when_one_fails(Throwable error) {
        when(runEngine.execute(0, List.of(FIRST))).thenThrow(error);
        ConsumerRecords<String, String> batch = batch(messages(0, FIRST), messages(2, SECOND));

        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment)).hasRootCause(error);

        verify(runEngine).execute(2, List.of(SECOND));
        verifyNoInteractions(acknowledgment);
    }

    /** Java can throw the same object twice, because it keeps a few errors ready for the case that memory is short. */
    @ParameterizedTest
    @MethodSource("errors")
    void should_throw_one_error_when_two_partitions_fail(Throwable error) {
        when(runEngine.execute(anyInt(), anyList())).thenThrow(error);
        ConsumerRecords<String, String> batch = batch(messages(0, FIRST), messages(2, SECOND));

        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment)).hasRootCause(error)
                .hasMessageContaining("order-command-0").hasMessageContaining("order-command-2");

        verify(runEngine).execute(0, List.of(FIRST));
        verify(runEngine).execute(2, List.of(SECOND));
        verifyNoInteractions(acknowledgment);
    }

    /** Spring Kafka stops all four threads when one Error leaves the listener. Then every partition stands still. */
    @Test
    void should_never_throw_an_error_of_the_jvm_when_engine_does() {
        when(runEngine.execute(0, List.of(FIRST))).thenThrow(new StackOverflowError("planted"));

        assertThatThrownBy(() -> consumer.settleBatch(batch(messages(0, FIRST)), acknowledgment))
                .isInstanceOf(RuntimeException.class);
    }

    /** The drills read the metrics before the first command comes. */
    @Test
    void should_show_every_metric_with_zero_when_the_service_starts() {
        assertThat(metrics()).containsOnly(
                entry("exchange.commands result=processed", 0.0), entry("exchange.commands result=duplicate", 0.0),
                entry("exchange.commands result=too_early", 0.0), entry("exchange.commands result=unreadable", 0.0),
                entry("exchange.trades", 0.0), entry("exchange.engine.batch", 0.0),
                entry("exchange.engine.errors", 0.0));
    }

    @Test
    void should_count_what_the_engine_did_when_batches_have_committed() {
        when(runEngine.execute(anyInt(), anyList()))
                .thenReturn(new BatchOutcome(5, 7, 2, 1), new BatchOutcome(10, 20, 30, 40));

        consumer.settleBatch(batch(messages(0, FIRST), messages(2, SECOND)), acknowledgment);

        assertThat(metrics()).contains(
                entry("exchange.commands result=processed", 15.0), entry("exchange.commands result=duplicate", 32.0),
                entry("exchange.commands result=too_early", 41.0), entry("exchange.trades", 27.0),
                entry("exchange.engine.batch", 2.0), entry("exchange.engine.errors", 0.0));
    }

    /** Partition 0 fails twice and partition 2 once. Nothing of these batches is stored. */
    @Test
    void should_count_only_the_errors_when_batches_have_failed() {
        doThrow(new StackOverflowError("planted")).when(runEngine).execute(0, List.of(FIRST));
        doThrow(new IllegalStateException("planted")).doReturn(ONE_RESTS).when(runEngine).execute(2, List.of(SECOND));
        ConsumerRecords<String, String> batch = batch(messages(0, FIRST), messages(2, SECOND));

        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment));
        assertThat(metrics()).contains(entry("exchange.commands result=processed", 0.0),
                entry("exchange.engine.batch", 0.0), entry("exchange.engine.errors", 2.0));

        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment));
        assertThat(metrics()).contains(entry("exchange.commands result=processed", 1.0),
                entry("exchange.engine.batch", 1.0), entry("exchange.engine.errors", 3.0));
    }

    @Test
    void should_measure_how_long_the_engine_needed() {
        when(runEngine.execute(0, List.of(FIRST))).thenAnswer(call -> {
            clock.add(Duration.ofMillis(30));
            return ONE_RESTS;
        });

        consumer.settleBatch(batch(messages(0, FIRST)), acknowledgment);

        assertThat(meters.find("exchange.engine.batch").timers())
                .extracting(timer -> timer.totalTime(TimeUnit.MILLISECONDS)).containsExactly(30.0);
    }

    /** The first message of a partition has the offset 40. */
    @Test
    void should_skip_and_count_when_message_cannot_be_read(CapturedOutput output) {
        ConsumerRecords<String, String> batch = batch(
                values(0, "no JSON", json(FIRST), null, json(SECOND)), values(2, json(FIRST).replace("PLACE:", "")));

        assertThatCode(() -> consumer.settleBatch(batch, acknowledgment)).doesNotThrowAnyException();

        verify(runEngine).execute(0, List.of(FIRST, SECOND));
        verifyNoMoreInteractions(runEngine);
        verify(acknowledgment).acknowledge();
        assertThat(metrics()).contains(entry("exchange.commands result=unreadable", 3.0),
                entry("exchange.commands result=processed", 1.0), entry("exchange.engine.errors", 0.0));
        assertThat(linesWith(output, "is not a command")).satisfiesExactly(
                line -> assertThat(line).contains(" WARN ", "order-command-0 at offset 40", "not JSON"),
                line -> assertThat(line).contains(" WARN ", "order-command-0 at offset 42"),
                line -> assertThat(line).contains(" WARN ", "order-command-2 at offset 40", "eventId"));
    }

    /** The engine can also throw an IllegalArgumentException. Its commands are good, so they are not skipped. */
    @Test
    void should_not_skip_when_the_engine_does_not_accept_an_argument() {
        when(runEngine.execute(0, List.of(FIRST))).thenThrow(new IllegalArgumentException("planted"));

        assertThatThrownBy(() -> consumer.settleBatch(batch(messages(0, FIRST)), acknowledgment))
                .hasRootCauseMessage("planted");

        verifyNoInteractions(acknowledgment);
        assertThat(metrics()).contains(
                entry("exchange.commands result=unreadable", 0.0), entry("exchange.engine.errors", 1.0));
    }

    /** Partition 2 fails twice. A message is skipped when Kafka does not deliver it again, and not before. */
    @Test
    void should_count_an_unreadable_message_once_when_its_batch_comes_again(CapturedOutput output) {
        doThrow(new IllegalStateException("planted"), new IllegalStateException("planted")).doReturn(ONE_RESTS)
                .when(runEngine).execute(2, List.of(SECOND));
        ConsumerRecords<String, String> batch = batch(values(0, "no JSON"), messages(2, SECOND));
        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment));
        assertThatThrownBy(() -> consumer.settleBatch(batch, acknowledgment));
        assertThat(metrics()).contains(entry("exchange.commands result=unreadable", 0.0));

        assertThatCode(() -> consumer.settleBatch(batch, acknowledgment)).doesNotThrowAnyException();

        assertThat(metrics()).contains(entry("exchange.commands result=unreadable", 1.0));
        assertThat(linesWith(output, "is not a command")).hasSize(1);
    }

    private static List<String> linesWith(CapturedOutput output, String text) {
        return output.toString().lines().filter(line -> line.contains(text)).toList();
    }

    /** Each metric with its tags, and its value. For the timer it is the number of batches. */
    private Map<String, Double> metrics() {
        return meters.getMeters().stream().collect(Collectors.toMap(
                meter -> meter.getId().getName() + meter.getId().getTags().stream()
                        .map(tag -> " " + tag.getKey() + "=" + tag.getValue()).collect(Collectors.joining()),
                meter -> meter.measure().iterator().next().getValue()));
    }

    private static Stream<Throwable> errors() {
        return Stream.of(new ClassCastException("planted"), new StackOverflowError("planted"));
    }

    @SafeVarargs
    private static ConsumerRecords<String, String> batch(List<ConsumerRecord<String, String>>... partitions) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> messages = new LinkedHashMap<>();
        for (List<ConsumerRecord<String, String>> partition : partitions) {
            messages.put(new TopicPartition("order-command", partition.get(0).partition()), partition);
        }
        return new ConsumerRecords<>(messages);
    }

    private static List<ConsumerRecord<String, String>> messages(int partition, OrderCommand... commands) {
        return values(partition, Arrays.stream(commands).map(OrderCommandConsumerTest::json).toArray(String[]::new));
    }

    private static String json(OrderCommand command) {
        return CODEC.write(command, "ALFA", Instant.EPOCH);
    }

    /** The first message of a partition has the offset 40. */
    private static List<ConsumerRecord<String, String>> values(int partition, String... values) {
        return IntStream.range(0, values.length)
                .mapToObj(i -> new ConsumerRecord<>("order-command", partition, 40L + i, "ALFA", values[i])).toList();
    }

    private static OrderCommand place(long orderId) {
        return new OrderCommand.Place("PLACE:" + orderId, orderId, new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
    }
}
