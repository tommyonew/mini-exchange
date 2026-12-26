package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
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

/** What Spring Kafka does with a batch that failed. The error handler really waits, so these tests take seconds. */
@ExtendWith(MockitoExtension.class)
@Timeout(60)
class KafkaConfigTest {

    private static final ConsumerRecords<String, String> BATCH = new ConsumerRecords<>(Map.of(
            new TopicPartition("order-command", 0), List.of(new ConsumerRecord<>("order-command", 0, 40, "ALFA", ""))));

    @Mock
    private Consumer<String, String> consumer;

    @Mock
    private MessageListenerContainer container;

    /** The times at which the batch came again. */
    private final List<Long> attempts = new ArrayList<>();

    private DefaultErrorHandler errorHandler;

    @BeforeEach
    void createErrorHandler() {
        errorHandler = new KafkaConfig().orderCommandErrorHandler();
        when(container.isRunning()).thenReturn(true);
    }

    /** Without our setting, Spring Kafka skips the batch after these errors (trap T20). */
    @ParameterizedTest
    @MethodSource("errorsThatSpringWouldSkip")
    void should_try_again_when_spring_would_skip_the_batch(Class<? extends Throwable> error) {
        errorHandler.handleBatch(new IllegalStateException(mock(error)), BATCH, consumer, container,
                () -> attempts.add(System.nanoTime()));

        assertThat(attempts).hasSize(1);
    }

    /** The default of Spring Kafka gives up after 9 attempts and does not wait between them. */
    @Test
    void should_try_again_every_second_when_the_error_stays() {
        errorHandler.handleBatch(new IllegalStateException("planted"), BATCH, consumer, container, () -> {
            attempts.add(System.nanoTime());
            if (attempts.size() < 12) {
                throw new IllegalStateException("planted");
            }
        });

        assertThat(attempts).hasSize(12);
        assertThat(IntStream.range(1, 12).mapToObj(i -> Duration.ofNanos(attempts.get(i) - attempts.get(i - 1))))
                .allSatisfy(wait -> assertThat(wait).isBetween(Duration.ofMillis(990), Duration.ofSeconds(4)));
    }

    private static Stream<Class<? extends Throwable>> errorsThatSpringWouldSkip() {
        return ExceptionClassifier.defaultFatalExceptionsList().stream();
    }
}
