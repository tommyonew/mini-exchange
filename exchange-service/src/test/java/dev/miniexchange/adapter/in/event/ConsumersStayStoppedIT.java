package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.domain.order.Side;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.listener.ContainerProperties;

/** Section 5.5, the stops after which the service does not start its consumers again, with the real Kafka. */
@ExtendWith(OutputCaptureExtension.class)
class ConsumersStayStoppedIT extends ConsumerIntegrationTest {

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

            assertThatItStaysStopped(listener());
            assertThat(twoThreads.wanted).as("threads of this one start").hasValue(3);
            assertThat(messagesToDeliver()).isEqualTo(1);
            assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
            assertThat(output).containsOnlyOnce("stay stopped").containsOnlyOnce("OutOfMemoryError: planted");
        } finally {
            settings.setListenerTaskExecutor(enoughThreads);
        }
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
}
