package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.listener.BatchInterceptor;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.test.annotation.DirtiesContext.HierarchyMode;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestContextManager;
import org.springframework.test.context.TestPropertySource;

/** Section 5.5, the stops after which the service does not start its consumers again, with the real Kafka. */
@ExtendWith(OutputCaptureExtension.class)
class ConsumersStayStoppedIT extends ConsumerIntegrationTest {

    @AfterEach
    void removeTheError() {
        failInTheConsumer(null);
    }

    @Test
    void should_stay_stopped_when_somebody_asked_for_the_stop() {
        startListener();

        listener().stop();

        assertThatTheyStayStopped(listener());
    }

    /** The order is not lost. It waits in Kafka until somebody starts the service again. */
    @Test
    void should_stay_stopped_when_a_consumer_has_an_error_of_the_jvm() throws Exception {
        AtomicInteger deliveries = new AtomicInteger();
        failInTheConsumer((batch, consumer) -> {
            deliveries.incrementAndGet();
            throw new OutOfMemoryError("planted");
        });
        startListener();
        long orderId = place(ALICE, "ALFA", Side.BUY, 9_100, 40);
        relay.execute();
        await().atMost(HANG_LIMIT).until(() -> !listener().isRunning());

        assertThatTheyStayStopped(listener());
        assertThat(deliveries).as("each new start would deliver the order again").hasValue(1);
        assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
        assertThat(messagesToDeliver()).isEqualTo(1);

        removeTheError();
        startListener();
        awaitThatPartition0IsRead();
        assertThat(orders()).containsExactly(orderId + " OPEN 0 1");
    }

    /** The second service has its own connections and its own names in the group. The first one must not notice. */
    @Test
    void should_stay_stopped_when_a_second_service_closes_while_its_consumers_are_away() throws Exception {
        TestContext second = new TestContextManager(SecondService.class).getTestContext();
        ConcurrentMessageListenerContainer<?, ?> itsListener = listenerOf(second.getApplicationContext());
        try {
            itsListener.start();
            awaitAllPartitions(itsListener);
            shutOut("exchange-2-0", itsListener);
            assertThatTheHealthCheckSays(HttpStatus.OK, "UP");
        } finally {
            second.markApplicationContextDirty(HierarchyMode.EXHAUSTIVE);
        }

        assertThatTheyStayStopped(itsListener, listener());
    }

    /** The first two have a thread already. They must not go on without the others. */
    @Test
    void should_stay_stopped_when_the_machine_has_no_thread_for_the_third_consumer(CapturedOutput output)
            throws Exception {
        startListener();
        ContainerProperties settings = listener().getContainerProperties();
        AsyncTaskExecutor enoughThreads = settings.getListenerTaskExecutor();
        TwoThreads twoThreads = new TwoThreads();
        settings.setListenerTaskExecutor(twoThreads);
        try {
            shutOut("exchange-1-1");
            place(ALICE, "ALFA", Side.BUY, 9_100, 40);
            relay.execute();
            await().atMost(HANG_LIMIT).until(() -> twoThreads.wanted.get() > 2);

            assertThatTheyStayStopped(listener());
            assertThat(twoThreads.wanted).as("threads of this one start").hasValue(3);
            assertThat(messagesToDeliver()).isEqualTo(1);
            assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
            assertThat(output).containsOnlyOnce("stay stopped").containsOnlyOnce("OutOfMemoryError: planted");
        } finally {
            settings.setListenerTaskExecutor(enoughThreads);
        }
    }

    /** Three times as long as the wait before a planned start. */
    private static void assertThatTheyStayStopped(ConcurrentMessageListenerContainer<?, ?>... listeners) {
        await().during(Duration.ofSeconds(3)).atMost(HANG_LIMIT)
                .until(() -> Stream.of(listeners).noneMatch(ConcurrentMessageListenerContainer::isRunning));
    }

    /** OrderCommandConsumer turns each error into an exception. So this one comes just before it. */
    @SuppressWarnings("unchecked")
    private void failInTheConsumer(BatchInterceptor<Object, Object> failure) {
        ((ConcurrentMessageListenerContainer<Object, Object>) listener()).setBatchInterceptor(failure);
    }

    private static class TwoThreads extends SimpleAsyncTaskExecutor {

        private final AtomicInteger wanted = new AtomicInteger();

        @Override
        protected void doExecute(Runnable consumer) {
            if (wanted.incrementAndGet() > 2) {
                throw new OutOfMemoryError("planted");
            }
            super.doExecute(consumer);
        }
    }

    @TestPropertySource(properties = "EXCHANGE_INSTANCE=exchange-2")
    static class SecondService extends IntegrationTest {
    }
}
