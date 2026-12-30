package dev.miniexchange.adapter.in.schedule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;

/**
 * The other tests of the timers name the class that they test. This one asks the whole service. Without its timer,
 * the relay or the sweeper would never run, and nothing else would tell.
 */
class TimersIT extends IntegrationTest {

    /** The integration tests set every tick to one day, so no timer runs by itself. */
    private static final Duration TICK = Duration.ofDays(1);

    @Autowired
    private ScheduledTaskHolder timers;

    @Test
    void should_have_a_timer_for_the_relay_the_sweeper_and_the_backlog_when_the_service_runs() {
        List<FixedDelayTask> tasks = timers.getScheduledTasks().stream()
                .map(ScheduledTask::getTask).map(FixedDelayTask.class::cast).toList();

        assertThat(tasks)
                .extracting(Object::toString, FixedDelayTask::getInitialDelayDuration,
                        FixedDelayTask::getIntervalDuration)
                .containsExactlyInAnyOrder(
                        tuple("dev.miniexchange.adapter.in.schedule.OutboxRelayScheduler.sendCommands", TICK, TICK),
                        tuple("dev.miniexchange.adapter.in.schedule.SweeperScheduler.reopenPending", TICK, TICK),
                        tuple("dev.miniexchange.adapter.in.schedule.BacklogScheduler.countBacklog", TICK, TICK));
    }
}
