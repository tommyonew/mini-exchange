package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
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

    private static Stream<Class<? extends Throwable>> errorsThatSpringWouldSkip() {
        return ExceptionClassifier.defaultFatalExceptionsList().stream();
    }

    private static ConsumerRecord<String, String> message(int partition, long offset) {
        return new ConsumerRecord<>("order-command", partition, offset, "ALFA", "{}");
    }
}
