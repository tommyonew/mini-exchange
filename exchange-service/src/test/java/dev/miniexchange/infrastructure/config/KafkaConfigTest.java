package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ExceptionClassifier;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.FixedBackOff;

/** What Spring Kafka does with a failed batch. The batch has two messages of partition 0 and two of partition 2. */
@ExtendWith(MockitoExtension.class)
@Timeout(60)
class KafkaConfigTest {

    private static final TopicPartition PARTITION_0 = new TopicPartition("order-command", 0);
    private static final TopicPartition PARTITION_2 = new TopicPartition("order-command", 2);
    private static final Exception ENGINE_ERROR = new IllegalStateException("the engine failed");
    private static final RuntimeException KAFKA_ERROR = new RuntimeException("the heartbeat failed");

    /** The consumer of the Kafka library for tests. It knows its partitions, its positions and what is paused. */
    private final MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);

    @Mock
    private MessageListenerContainer container;

    private final AtomicInteger backOffs = new AtomicInteger();
    private final AtomicInteger attempts = new AtomicInteger();

    private DefaultErrorHandler errorHandler;
    private ConsumerRecords<String, String> batch;

    @BeforeEach
    void readTheBatch() {
        lenient().when(container.isRunning()).thenReturn(true);
        errorHandler = new KafkaConfig().orderCommandErrorHandler(() -> () -> {
            backOffs.incrementAndGet();
            return 1;
        });
        backOffs.set(0);
        consumer.subscribe(List.of("order-command"));
        consumer.rebalance(List.of(PARTITION_0, PARTITION_2));
        consumer.updateBeginningOffsets(Map.of(PARTITION_0, 40L, PARTITION_2, 70L));
        Stream.of(message(0, 40), message(0, 41), message(2, 70), message(2, 71)).forEach(consumer::addRecord);
        batch = consumer.poll(Duration.ZERO);
    }

    /** Any other number of attempts would skip an accepted order at some time. */
    @Test
    void should_wait_one_second_and_never_give_up() {
        FixedBackOff backOff = new KafkaConfig().orderCommandBackOff();

        assertThat(backOff.getInterval()).isEqualTo(1_000);
        assertThat(backOff.getMaxAttempts()).isEqualTo(9_223_372_036_854_775_807L);
    }

    /** Only then the numbers above count. The batch is done at the fifth attempt. */
    @Test
    void should_ask_the_back_off_before_each_attempt() {
        errorHandler.handleBatch(ENGINE_ERROR, batch, consumer, container, () -> {
            if (attempts.incrementAndGet() < 5) {
                throw new IllegalStateException("the engine failed again");
            }
        });

        assertThat(attempts).hasValue(5);
        assertThat(backOffs).hasValue(5);
    }

    /** Without our setting, Spring Kafka skips the batch after these errors (trap T20). */
    @ParameterizedTest
    @MethodSource("errorsThatSpringWouldSkip")
    void should_try_again_when_spring_would_skip_the_batch(Class<? extends Throwable> error) {
        errorHandler.handleBatch(
                new IllegalStateException(mock(error)), batch, consumer, container, attempts::incrementAndGet);

        assertThat(attempts).hasValue(1);
    }

    /** Otherwise Kafka would deliver the batch once more, although it is done. */
    @Test
    void should_stay_behind_the_batch_when_the_next_attempt_succeeds() {
        handleTheFailedBatch();

        assertThat(attempts).hasValue(1);
        assertThat(consumer.position(PARTITION_0)).isEqualTo(42);
        assertThat(consumer.position(PARTITION_2)).isEqualTo(72);
    }

    /** Otherwise Spring Kafka goes on behind the batch, and the next acknowledgment skips its orders. */
    @Test
    void should_go_back_to_the_start_of_the_batch_when_kafka_fails_during_the_wait() {
        consumer.schedulePollTask(() -> {
            throw KAFKA_ERROR;
        });

        assertThatThrownBy(this::handleTheFailedBatch).isSameAs(KAFKA_ERROR);

        assertThat(consumer.position(PARTITION_0)).isEqualTo(40);
        assertThat(consumer.position(PARTITION_2)).isEqualTo(70);
        assertThat(consumer.paused()).isEmpty();
        assertThat(attempts).hasValue(0);
    }

    /** Kafka refuses a new position for a partition that now belongs to another consumer. */
    @Test
    void should_go_back_only_on_the_partitions_it_still_has_when_one_is_lost_during_the_wait() {
        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(PARTITION_2));
            throw KAFKA_ERROR;
        });

        assertThatThrownBy(this::handleTheFailedBatch).isSameAs(KAFKA_ERROR);

        assertThat(consumer.assignment()).containsExactly(PARTITION_2);
        assertThat(consumer.position(PARTITION_2)).isEqualTo(70);
    }

    /** The Kafka client leaves the mark on the thread. With it every acknowledgment would fail, for ever. */
    @Test
    void should_leave_no_interrupt_on_the_thread_when_one_breaks_off_the_wait() {
        consumer.schedulePollTask(() -> {
            throw new InterruptException(new InterruptedException("planted"));
        });

        assertThatThrownBy(this::handleTheFailedBatch).isInstanceOf(InterruptException.class);

        boolean interrupted = Thread.interrupted();
        assertThat(interrupted).isFalse();
        assertThat(consumer.position(PARTITION_0)).isEqualTo(40);
    }

    private void handleTheFailedBatch() {
        errorHandler.handleBatch(ENGINE_ERROR, batch, consumer, container, attempts::incrementAndGet);
    }

    private static Stream<Class<? extends Throwable>> errorsThatSpringWouldSkip() {
        return ExceptionClassifier.defaultFatalExceptionsList().stream();
    }

    private static ConsumerRecord<String, String> message(int partition, long offset) {
        return new ConsumerRecord<>("order-command", partition, offset, "ALFA", "{}");
    }
}
