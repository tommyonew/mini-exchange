package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.support.Acknowledgment;

/** What the log shows while a partition stands still. The same batch comes again every second, maybe for hours. */
@ExtendWith(OutputCaptureExtension.class)
class OrderCommandConsumerLogTest {

    private static final BatchOutcome ONE_RESTS = new BatchOutcome(1, 0, 0, 0);

    private final RunEngineUseCase runEngine = mock(RunEngineUseCase.class);

    private final OrderCommandConsumer consumer =
            new OrderCommandConsumer(runEngine, new OrderCommandCodec(), new SimpleMeterRegistry());

    @Test
    void should_log_the_error_once_when_the_batch_fails_again_and_again(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));

        fail(59, batch(40, 0));

        assertThat(linesOf(output)).singleElement().asString()
                .contains(" ERROR ", "order-command-0 stands still at offset 40");
        assertThat(output).containsOnlyOnce("java.lang.ClassCastException: planted");
    }

    /** The last error gives the text, because its details may have changed. */
    @Test
    void should_write_one_short_line_when_the_error_stays_for_a_minute(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));
        fail(119, batch(40, 0));
        engineFailsWith(new ClassCastException("planted later"));

        fail(1, batch(40, 0));

        assertThat(linesOf(output)).satisfiesExactly(
                line -> assertThat(line).contains(" ERROR "),
                line -> assertThat(line).contains(" WARN ", "order-command-0 still stands still at offset 40",
                        "60 times", "java.lang.ClassCastException: planted"),
                line -> assertThat(line).contains(" WARN ", "120 times", "ClassCastException: planted later"));
    }

    @Test
    void should_log_again_when_the_error_is_another_one(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));
        fail(3, batch(40, 0));
        engineFailsWith(new StackOverflowError("planted"));

        fail(3, batch(40, 0));

        assertThat(linesOf(output)).hasSize(2).allSatisfy(line -> assertThat(line).contains(" ERROR "));
        assertThat(output).containsOnlyOnce("java.lang.StackOverflowError: planted");
    }

    /** Another service had the partition for a while, so this is not the old failure. */
    @Test
    void should_log_again_when_another_batch_fails(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));
        fail(3, batch(40, 0));

        fail(3, batch(77, 0));

        assertThat(linesOf(output)).satisfiesExactly(
                line -> assertThat(line).contains(" ERROR ", "offset 40"),
                line -> assertThat(line).contains(" ERROR ", "offset 77"));
    }

    @Test
    void should_log_each_partition_when_two_fail(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));

        fail(3, batch(40, 0, 2));

        assertThat(linesOf(output)).hasSize(2).allSatisfy(line -> assertThat(line).contains(" ERROR "))
                .anySatisfy(line -> assertThat(line).contains("order-command-0"))
                .anySatisfy(line -> assertThat(line).contains("order-command-2"));
    }

    /** The third batch works too, and that is nothing to tell. The fourth one is a new failure. */
    @Test
    void should_log_that_the_partition_runs_again_when_the_failure_is_over(CapturedOutput output) {
        engineFailsWith(new ClassCastException("planted"));
        fail(3, batch(40, 0));
        engineWorks();
        consumer.settleBatch(batch(40, 0), mock(Acknowledgment.class));
        consumer.settleBatch(batch(41, 0), mock(Acknowledgment.class));
        engineFailsWith(new ClassCastException("planted"));

        fail(3, batch(40, 0));

        assertThat(linesOf(output)).satisfiesExactly(
                line -> assertThat(line).contains(" ERROR "),
                line -> assertThat(line).contains(" INFO ", "order-command-0 runs again"),
                line -> assertThat(line).contains(" ERROR "));
    }

    private void fail(int times, ConsumerRecords<String, String> batch) {
        IntStream.range(0, times).forEach(attempt ->
                assertThatThrownBy(() -> consumer.settleBatch(batch, mock(Acknowledgment.class))));
    }

    private void engineFailsWith(Throwable error) {
        doThrow(error).when(runEngine).execute(anyInt(), anyList());
    }

    private void engineWorks() {
        doReturn(ONE_RESTS).when(runEngine).execute(anyInt(), anyList());
    }

    private static ConsumerRecords<String, String> batch(long offset, Integer... partitions) {
        String message = new OrderCommandCodec().write(new OrderCommand.Cancel("CANCEL:12", 12), "ALFA", Instant.EPOCH);
        return new ConsumerRecords<>(Stream.of(partitions)
                .collect(Collectors.toMap(partition -> new TopicPartition("order-command", partition),
                        partition -> List.of(new ConsumerRecord<>("order-command", partition, offset, "", message)))));
    }

    /** Without the lines of a stack trace. */
    private static List<String> linesOf(CapturedOutput output) {
        return output.toString().lines().filter(line -> line.matches(".* (INFO|WARN|ERROR) .* order-command-.*"))
                .toList();
    }
}
