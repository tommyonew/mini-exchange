package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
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
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
import org.springframework.kafka.support.Acknowledgment;

/** What the consumer does with one batch. With the batch size of today, a real one never holds two partitions. */
@ExtendWith(MockitoExtension.class)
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

    private OrderCommandConsumer consumer;

    @BeforeEach
    void createConsumer() {
        consumer = new OrderCommandConsumer(runEngine, CODEC);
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

    /** Spring Kafka stops the thread of a listener that throws an Error. Then the partition would stand still. */
    @Test
    void should_never_throw_an_error_of_the_jvm_when_engine_does() {
        when(runEngine.execute(0, List.of(FIRST))).thenThrow(new StackOverflowError("planted"));

        assertThatThrownBy(() -> consumer.settleBatch(batch(messages(0, FIRST)), acknowledgment))
                .isInstanceOf(RuntimeException.class);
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
        return values(partition, Arrays.stream(commands)
                .map(command -> CODEC.write(command, "ALFA", Instant.EPOCH)).toArray(String[]::new));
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
