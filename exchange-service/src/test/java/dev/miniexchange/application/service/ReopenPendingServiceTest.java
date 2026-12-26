package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.out.ReopenPendingPort;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Which cut-off the sweeper takes. SweeperIT checks what it opens. */
@ExtendWith(MockitoExtension.class)
class ReopenPendingServiceTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-25T03:07:00.123456789Z"), ZoneOffset.UTC);

    @Mock
    private ReopenPendingPort outbox;

    /**
     * The relay cuts its time to microseconds, so the sweeper cuts too. The driver would round up, and then a row that
     * was sent exactly at the cut-off would open.
     */
    @Test
    void should_open_what_is_older_than_the_cut_off_of_the_settings_when_it_runs() {
        ReopenPendingService sweeper = new ReopenPendingService(
                outbox, new ExchangeSettings(500, Duration.ofMinutes(7), 20_000), CLOCK);
        when(outbox.reopenPending(Instant.parse("2026-12-25T03:00:00.123456Z"))).thenReturn(3);

        assertThat(sweeper.execute()).isEqualTo(3);
    }
}
