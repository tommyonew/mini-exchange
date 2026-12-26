package dev.miniexchange.adapter.in.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.service.ExchangeSettings;
import dev.miniexchange.infrastructure.config.ExchangeConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.test.annotation.DirtiesContext;

class OutboxRelaySchedulerTest {

    /** What one tick does. A full batch has 500 commands. Each relay ends with an error, so that no loop is endless. */
    @Nested
    @ExtendWith(MockitoExtension.class)
    class Tick {

        @Mock
        private RelayOutboxUseCase relay;

        private final Error oneRunTooMany = new AssertionError("One run too many");

        private final MeterRegistry meters = new SimpleMeterRegistry();

        private OutboxRelayScheduler scheduler;

        @BeforeEach
        void createScheduler() {
            scheduler = new OutboxRelayScheduler(
                    relay, new ExchangeSettings(500, Duration.ofMinutes(5), 20_000), meters);
        }

        @Test
        void should_run_again_at_once_when_batch_was_full() {
            when(relay.execute()).thenReturn(500, 500, 3).thenThrow(oneRunTooMany);

            scheduler.sendCommands();

            verify(relay, times(3)).execute();
        }

        @ParameterizedTest
        @ValueSource(ints = {0, 1, 499})
        void should_stop_when_batch_was_not_full(int commands) {
            when(relay.execute()).thenReturn(commands).thenThrow(oneRunTooMany);

            scheduler.sendCommands();

            verify(relay, times(1)).execute();
        }

        @Test
        void should_count_every_command_when_batches_were_sent() {
            when(relay.execute()).thenReturn(500, 3).thenThrow(oneRunTooMany);

            scheduler.sendCommands();

            assertThat(meters.get("exchange.relay.sent").counter().count()).isEqualTo(503);
        }

        /** The first batch is committed, so its commands count. The timer gets the error of the second one. */
        @Test
        void should_count_the_earlier_batch_when_a_later_one_fails() {
            when(relay.execute()).thenReturn(500).thenThrow(new IllegalStateException("planted"));

            assertThatThrownBy(() -> scheduler.sendCommands()).hasMessage("planted");

            assertThat(meters.get("exchange.relay.sent").counter().count()).isEqualTo(500);
        }
    }

    /** The timer of Spring with the real application.yaml. It stops after this class, and it needs no database. */
    @Nested
    @SpringBootTest(classes = {ExchangeConfig.class, OutboxRelayScheduler.class, SimpleMeterRegistry.class,
        FailsWhenAsked.class}, webEnvironment = WebEnvironment.NONE)
    @ImportAutoConfiguration(TaskSchedulingAutoConfiguration.class)
    @ExtendWith(OutputCaptureExtension.class)
    @DirtiesContext
    class Timer {

        /** Only stops a test that hangs. */
        private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

        @Autowired
        private ScheduledTaskHolder timers;

        @Autowired
        private FailsWhenAsked relay;

        @Test
        void should_wait_one_tick_when_service_starts_and_between_runs() {
            assertThat(timers.getScheduledTasks()).singleElement()
                    .extracting(timer -> timer.getTask()).isInstanceOfSatisfying(FixedDelayTask.class, task -> {
                        assertThat(task.getInitialDelayDuration()).isEqualTo(Duration.ofMillis(10));
                        assertThat(task.getIntervalDuration()).isEqualTo(Duration.ofMillis(10));
                    });
        }

        @Test
        void should_log_once_and_go_on_when_a_run_failed(CapturedOutput output) {
            relay.failNextRun.set(true);

            await().atMost(HANG_LIMIT)
                    .untilAsserted(() -> assertThat(output).contains("IllegalStateException: planted"));
            int runs = relay.runs.get();
            await().atMost(HANG_LIMIT)
                    .untilAsserted(() -> assertThat(relay.runs).hasValueGreaterThan(runs + 1));
            assertThat(output.toString().lines().filter(line -> line.contains(" ERROR "))).hasSize(1);
            assertThat(output).containsOnlyOnce("IllegalStateException: planted");
        }
    }

    /**
     * A test does not see what was logged during another test. So it asks for the error when it is ready to see it.
     * The timer runs for about two seconds, so only a loop without an end comes to 100,000 runs.
     */
    static class FailsWhenAsked implements RelayOutboxUseCase {

        private final AtomicBoolean failNextRun = new AtomicBoolean();
        private final AtomicInteger runs = new AtomicInteger();

        @Override
        public int execute() {
            if (runs.incrementAndGet() > 100_000 || failNextRun.getAndSet(false)) {
                throw new IllegalStateException("planted");
            }
            return 0;
        }
    }
}
