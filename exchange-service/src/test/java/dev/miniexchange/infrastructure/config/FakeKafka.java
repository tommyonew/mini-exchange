package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

/** Takes the place of Kafka behind the listener of Spring. Each consumer does what a test asks for. */
class FakeKafka extends DefaultKafkaConsumerFactory<Object, Object> {

    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    /** Every consumer that Spring has made, the oldest first. Each start of the listener makes four. */
    private final List<FakeConsumer> consumers = new CopyOnWriteArrayList<>();

    /** Runs when the listener makes a consumer with this number. The first one has number 1. */
    private final Map<Integer, Runnable> beforeConsumer = new ConcurrentHashMap<>();

    /** Runs once, at the first question of a start, when the listener does not run yet. */
    private final AtomicReference<Runnable> beforeStart = new AtomicReference<>(() -> { });

    FakeKafka() {
        super(Map.of("group.id", "exchange-engine", "auto.offset.reset", "earliest", "enable.auto.commit", false));
    }

    void beforeConsumer(int number, Runnable step) {
        beforeConsumer.put(number, step);
    }

    void beforeNextStart(Runnable step) {
        beforeStart.set(step);
    }

    int madeConsumers() {
        return consumers.size();
    }

    /** The four consumers of the last start, when all of them are at work. */
    List<FakeConsumer> lastFour() {
        List<FakeConsumer> last = consumers.subList(consumers.size() - 4, consumers.size());
        await().atMost(HANG_LIMIT).until(() -> last.stream().allMatch(consumer -> consumer.thread != null));
        return last;
    }

    /** Waits for ever, like the thread of a consumer that was shut out. Only an interrupt ends it. */
    static Thread startHeartbeatThread() {
        Thread thread = new Thread(LockSupport::park, "kafka-coordinator-heartbeat-thread | exchange-engine");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    FakeConsumer lastConsumer() {
        return consumers.get(consumers.size() - 1);
    }

    @Override
    protected Consumer<Object, Object> createRawConsumer(Map<String, Object> settings) {
        beforeConsumer.getOrDefault(consumers.size() + 1, () -> { }).run();
        FakeConsumer consumer = new FakeConsumer();
        consumers.add(consumer);
        return consumer;
    }

    @Override
    public Map<String, Object> getConfigurationProperties() {
        beforeStart.getAndSet(() -> { }).run();
        return super.getConfigurationProperties();
    }

    static class FakeConsumer extends MockConsumer<Object, Object> {

        private final BlockingQueue<Runnable> steps = new LinkedBlockingQueue<>();
        private volatile Collection<FakeConsumer> endsAfter = List.of();
        private volatile Thread thread;
        private volatile String refusedStep = "none";
        private volatile KafkaException refusal;

        FakeConsumer() {
            super(OffsetResetStrategy.EARLIEST);
        }

        @Override
        public ConsumerRecords<Object, Object> poll(Duration timeout) {
            thread = Thread.currentThread();
            try {
                Runnable step = steps.poll(5, TimeUnit.MILLISECONDS);
                if (step != null) {
                    step.run();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return ConsumerRecords.empty();
        }

        @Override
        public void commitSync() {
            refuse("commitSync");
        }

        @Override
        public void unsubscribe() {
            super.unsubscribe();
            refuse("unsubscribe");
        }

        @Override
        public void close() {
            thread = Thread.currentThread();        // it may never have polled, when the start broke off
            endsAfter.forEach(FakeConsumer::awaitEnd);
            super.close();
            refuse("close");
        }

        private void refuse(String step) {
            if (step.equals(refusedStep)) {
                throw refusal;
            }
        }

        /** The Kafka client throws the error in this step. */
        void failsIn(String step, KafkaException error) {
            refusal = error;
            refusedStep = step;
        }

        void isShutOut() {
            isShutOutAfter(() -> { });
        }

        void isShutOutAfter(Runnable step) {
            steps.add(() -> {
                step.run();
                throw new FencedInstanceIdException("planted");
            });
        }

        /** Kafka answers the join, maybe with no partition at all. Returns when the listener has heard it. */
        void joins(TopicPartition... partitions) {
            List.of(partitions).forEach(partition -> updateBeginningOffsets(Map.of(partition, 0L)));
            FutureTask<Void> answer = new FutureTask<>(() -> rebalance(List.of(partitions)), null);
            steps.add(answer);
            assertThat(answer).succeedsWithin(HANG_LIMIT);
        }

        void joinsAfter(Runnable step) {
            steps.add(() -> {
                step.run();
                rebalance(List.of());
            });
        }

        /** The Kafka client does this at its first join. */
        Thread startsAHeartbeatThread() {
            CompletableFuture<Thread> heartbeat = new CompletableFuture<>();
            steps.add(() -> heartbeat.complete(startHeartbeatThread()));
            return heartbeat.orTimeout(HANG_LIMIT.toSeconds(), TimeUnit.SECONDS).join();
        }

        /** Works on a batch. Meanwhile it does not hear that the listener stops. */
        void works(CountDownLatch endOfTheBatch) {
            steps.add(() -> assertThat(endOfTheBatch).satisfies(end -> end.await(60, TimeUnit.SECONDS)));
        }

        void hasAnErrorOfTheJvm() {
            steps.add(() -> {
                throw new OutOfMemoryError("planted");
            });
        }

        /** The end of this consumer waits until the threads of the others have ended. */
        void endsAfter(Collection<FakeConsumer> others) {
            endsAfter = others;
        }

        /** Then the listener knows it too, because it hears of the end on this thread. */
        void awaitEnd() {
            try {
                thread.join(HANG_LIMIT.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
