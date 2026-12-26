package dev.miniexchange.adapter.in.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.ReopenPendingUseCase;
import dev.miniexchange.infrastructure.config.ExchangeConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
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

class SweeperSchedulerTest {

    /** What one tick does. */
    @Nested
    @ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
    class Tick {

        @Mock
        private ReopenPendingUseCase sweeper;

        private final MeterRegistry meters = new SimpleMeterRegistry();

        private SweeperScheduler scheduler;

        @BeforeEach
        void createScheduler() {
            scheduler = new SweeperScheduler(sweeper, meters);
        }

        @Test
        void should_count_every_command_when_runs_have_opened_some() {
            when(sweeper.execute()).thenReturn(2, 0, 3);

            scheduler.reopenPending();
            scheduler.reopenPending();
            scheduler.reopenPending();

            assertThat(meters.get("exchange.sweeper.reopened").counter().count()).isEqualTo(5);
        }

        @Test
        void should_log_the_number_once_when_a_run_has_opened_commands(CapturedOutput output) {
            when(sweeper.execute()).thenReturn(3);

            scheduler.reopenPending();

            assertThat(linesOfTheSweeper(output)).singleElement().asString().contains("3 commands");
        }

        @Test
        void should_count_and_log_when_a_run_has_opened_one_command(CapturedOutput output) {
            when(sweeper.execute()).thenReturn(1);

            scheduler.reopenPending();

            assertThat(meters.get("exchange.sweeper.reopened").counter().count()).isEqualTo(1);
            assertThat(linesOfTheSweeper(output)).singleElement().asString().contains("1 commands");
        }

        /** Almost every run is such a run. A mock answers 0. */
        @Test
        void should_log_nothing_when_a_run_has_opened_nothing(CapturedOutput output) {
            scheduler.reopenPending();

            verify(sweeper).execute();
            assertThat(linesOfTheSweeper(output)).isEmpty();
        }

        private List<String> linesOfTheSweeper(CapturedOutput output) {
            return output.toString().lines().filter(line -> line.contains("SweeperScheduler")).toList();
        }
    }

    /** The timer of Spring with a short tick. It stops after this class, and it needs no database. */
    @Nested
    @SpringBootTest(classes = {ExchangeConfig.class, SweeperScheduler.class, SimpleMeterRegistry.class,
        FailsWhenAsked.class}, properties = "exchange.sweeper.tick=20ms", webEnvironment = WebEnvironment.NONE)
    @ImportAutoConfiguration(TaskSchedulingAutoConfiguration.class)
    @ExtendWith(OutputCaptureExtension.class)
    @DirtiesContext
    class Timer {

        /** Only stops a test that hangs. */
        private static final Duration HANG_LIMIT = Duration.ofSeconds(60);

        @Autowired
        private ScheduledTaskHolder timers;

        @Autowired
        private FailsWhenAsked sweeper;

        @Test
        void should_wait_one_tick_of_the_settings_when_service_starts_and_between_runs() {
            assertThat(timers.getScheduledTasks()).singleElement()
                    .extracting(timer -> timer.getTask()).isInstanceOfSatisfying(FixedDelayTask.class, task -> {
                        assertThat(task.getInitialDelayDuration()).isEqualTo(Duration.ofMillis(20));
                        assertThat(task.getIntervalDuration()).isEqualTo(Duration.ofMillis(20));
                    });
        }

        @Test
        void should_log_once_and_go_on_when_a_run_failed(CapturedOutput output) {
            sweeper.failNextRun.set(true);

            await().atMost(HANG_LIMIT)
                    .untilAsserted(() -> assertThat(output).contains("IllegalStateException: planted"));
            int runs = sweeper.runs.get();
            await().atMost(HANG_LIMIT)
                    .untilAsserted(() -> assertThat(sweeper.runs).hasValueGreaterThan(runs + 1));
            assertThat(output.toString().lines().filter(line -> line.contains(" ERROR "))).hasSize(1);
            assertThat(output).containsOnlyOnce("IllegalStateException: planted");
        }
    }

    /** A test does not see what was logged during another test. So it asks for the error when it is ready to see it. */
    static class FailsWhenAsked implements ReopenPendingUseCase {

        private final AtomicBoolean failNextRun = new AtomicBoolean();
        private final AtomicInteger runs = new AtomicInteger();

        @Override
        public int execute() {
            runs.incrementAndGet();
            if (failNextRun.getAndSet(false)) {
                throw new IllegalStateException("planted");
            }
            return 0;
        }
    }
}
