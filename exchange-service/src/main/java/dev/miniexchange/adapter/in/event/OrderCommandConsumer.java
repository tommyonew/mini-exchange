package dev.miniexchange.adapter.in.event;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads the commands of section 5.3 from Kafka and gives them to the engine, partition by partition. An error of the
 * engine is never a skip: the batch is not acknowledged, and KafkaConfig delivers it again.
 */
@Slf4j
@Component
public class OrderCommandConsumer {

    /**
     * About one reminder in a minute when an attempt fails at once. With PostgreSQL down an attempt takes about
     * 4 seconds, so there the reminder comes about every 4 minutes.
     */
    private static final int FAILURES_FOR_EACH_REMINDER = 60;

    private final RunEngineUseCase runEngine;
    private final OrderCommandCodec codec;
    private final Meters meters;

    /** The partitions that stand still. Two threads can hold the same partition for a moment (trap T18). */
    private final Map<TopicPartition, Failure> failures = new ConcurrentHashMap<>();

    public OrderCommandConsumer(RunEngineUseCase runEngine, OrderCommandCodec codec, MeterRegistry registry) {
        this.runEngine = runEngine;
        this.codec = codec;
        this.meters = new Meters(registry);
    }

    @KafkaListener(topics = "#{orderCommandTopic.name()}")
    public void settleBatch(ConsumerRecords<String, String> batch, Acknowledgment acknowledgment) {
        Map<TopicPartition, Throwable> errors = new LinkedHashMap<>();
        List<Unreadable> unreadable = new ArrayList<>();
        for (TopicPartition partition : batch.partitions()) {
            List<ConsumerRecord<String, String>> messages = batch.records(partition);
            try {
                settle(partition, read(messages, unreadable));
                reportRecovery(partition);
            } catch (Throwable error) {
                reportFailure(partition, messages.get(0).offset(), error);
                errors.put(partition, error);
            }
        }
        if (!errors.isEmpty()) {
            // Never the error itself: after an Error of the JVM, Spring Kafka stops all four threads of the listener.
            throw new IllegalStateException("The engine failed for " + errors.keySet(),
                    errors.values().iterator().next());
        }
        unreadable.forEach(this::skip);
        acknowledgment.acknowledge();
    }

    /** Collects the messages that are no commands. They are skipped only when the whole batch is done. */
    private List<OrderCommand> read(List<ConsumerRecord<String, String>> messages, List<Unreadable> unreadable) {
        List<OrderCommand> commands = new ArrayList<>();
        for (ConsumerRecord<String, String> message : messages) {
            try {
                commands.add(codec.read(message.value()));
            } catch (IllegalArgumentException e) {
                unreadable.add(new Unreadable(message, e.getMessage()));
            }
        }
        return commands;
    }

    /** The batch has committed when the engine returns. After an error, nothing of it is stored and nothing counts. */
    private void settle(TopicPartition partition, List<OrderCommand> commands) {
        if (commands.isEmpty()) {
            return;
        }
        Timer.Sample start = Timer.start(meters.registry);
        BatchOutcome outcome = runEngine.execute(partition.partition(), commands);
        start.stop(meters.batches);
        meters.processed.increment(outcome.processed());
        meters.duplicates.increment(outcome.duplicates());
        meters.tooEarly.increment(outcome.tooEarly());
        meters.trades.increment(outcome.trades());
    }

    /** The same batch fails every second, maybe for hours. So the error is logged once, and then only a reminder. */
    private void reportFailure(TopicPartition partition, long offset, Throwable error) {
        meters.errors.increment();
        Failure failure = failures.compute(partition, (key, last) -> Failure.after(last, offset, error));
        if (failure.times() == 1) {
            log.error("{} stands still at offset {}, and its batch comes again every second", partition, offset, error);
        } else if (failure.times() % FAILURES_FOR_EACH_REMINDER == 0) {
            log.warn("{} still stands still at offset {}, and its batch has failed {} times: {}", partition, offset,
                    failure.times(), error.toString());
        }
    }

    private void reportRecovery(TopicPartition partition) {
        if (failures.remove(partition) != null) {
            log.info("{} runs again", partition);
        }
    }

    /** Nothing gets lost here, because the sweeper sends the command again from the outbox. */
    private void skip(Unreadable unreadable) {
        ConsumerRecord<String, String> message = unreadable.message();
        log.warn("The message in {}-{} at offset {} is skipped, because it is not a command: {}",
                message.topic(), message.partition(), message.offset(), unreadable.reason());
        meters.unreadable.increment();
    }

    /** The text of an error may change each time, for example a time in it. So only its type makes a new failure. */
    private record Failure(long offset, Class<?> type, int times) {

        private static Failure after(Failure last, long offset, Throwable error) {
            boolean sameAsBefore = last != null && last.offset == offset && last.type == error.getClass();
            return new Failure(offset, error.getClass(), sameAsBefore ? last.times + 1 : 1);
        }
    }

    private record Unreadable(ConsumerRecord<String, String> message, String reason) {
    }

    /** The metrics of section 5.4. They exist from the start, so a reader finds 0 and not nothing. */
    private static final class Meters {

        private final MeterRegistry registry;
        private final Counter processed;
        private final Counter duplicates;
        private final Counter tooEarly;
        private final Counter unreadable;
        private final Counter trades;
        private final Counter errors;
        private final Timer batches;

        private Meters(MeterRegistry registry) {
            this.registry = registry;
            this.processed = registry.counter("exchange.commands", "result", "processed");
            this.duplicates = registry.counter("exchange.commands", "result", "duplicate");
            this.tooEarly = registry.counter("exchange.commands", "result", "too_early");
            this.unreadable = registry.counter("exchange.commands", "result", "unreadable");
            this.trades = registry.counter("exchange.trades");
            this.errors = registry.counter("exchange.engine.errors");
            this.batches = registry.timer("exchange.engine.batch");
        }
    }
}
