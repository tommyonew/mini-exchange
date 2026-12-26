package dev.miniexchange.adapter.in.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.port.out.CountBacklogPort;
import dev.miniexchange.application.service.BacklogGuard;
import dev.miniexchange.infrastructure.config.ExchangeConfig;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.test.annotation.DirtiesContext;

/**
 * The timer on the scheduler of the service, without a database and without Kafka. DirtiesContext stops the timer after
 * the last test.
 */
@SpringBootTest(properties = "exchange.backlog.tick=20ms", webEnvironment = WebEnvironment.NONE, classes = {
    ExchangeConfig.class, BacklogGuard.class, BacklogScheduler.class, BacklogSchedulerTest.Database.class})
@ImportAutoConfiguration(TaskSchedulingAutoConfiguration.class)
@DirtiesContext
class BacklogSchedulerTest {

    private static final Duration LIMIT = Duration.ofSeconds(10);

    @Autowired
    private BacklogGuard backlog;

    @Autowired
    private BacklogScheduler scheduler;

    @Autowired
    private Database database;

    @Autowired
    private ScheduledTaskHolder timers;

    @Test
    void should_wait_one_tick_of_the_settings_when_the_service_starts_and_after_each_count() {
        assertThat(timers.getScheduledTasks()).extracting(ScheduledTask::getTask)
                .singleElement()
                .isInstanceOfSatisfying(FixedDelayTask.class, timer -> {
                    assertThat(timer.getInitialDelayDuration()).isEqualTo(Duration.ofMillis(20));
                    assertThat(timer.getIntervalDuration()).isEqualTo(Duration.ofMillis(20));
                });
    }

    @Test
    void should_keep_the_last_count_and_go_on_when_the_database_is_down() {
        database.answer = () -> 20_000;
        await().atMost(LIMIT).untilAsserted(() -> assertThat(backlog.waiting()).isEqualTo(20_000));

        database.answer = () -> {
            throw new DataAccessResourceFailureException("The database is down");
        };
        int countsBefore = database.counts.get();
        await().atMost(LIMIT).untilAsserted(() ->
                assertThat(database.counts).hasValueGreaterThanOrEqualTo(countsBefore + 3));
        assertThat(backlog.waiting()).isEqualTo(20_000);
        assertThat(backlog.isFull()).isTrue();

        database.answer = () -> 5;
        await().atMost(LIMIT).untilAsserted(() -> assertThat(backlog.waiting()).isEqualTo(5));
    }

    /** Spring logs an error only when the timer gets it. A swallowed error would hide that the count is old. */
    @Test
    void should_throw_the_error_on_when_the_count_failed() {
        database.answer = () -> {
            throw new DataAccessResourceFailureException("The database is down");
        };

        assertThatThrownBy(() -> scheduler.countBacklog()).isInstanceOf(DataAccessResourceFailureException.class)
                .hasMessage("The database is down");
    }

    static class Database implements CountBacklogPort {

        private final AtomicInteger counts = new AtomicInteger();
        private volatile LongSupplier answer = () -> 0;

        @Override
        public long countWaiting() {
            counts.incrementAndGet();
            return answer.getAsLong();
        }
    }
}
