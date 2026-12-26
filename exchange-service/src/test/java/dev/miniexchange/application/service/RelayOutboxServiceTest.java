package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.out.PublishCommandsPort;
import dev.miniexchange.application.port.out.RelayOutboxPort;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** How the relay calls its ports. RelayOutboxIT checks what it sends and stores. */
@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class RelayOutboxServiceTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-25T03:00:00Z"), ZoneOffset.UTC);

    @Mock
    private RelayOutboxPort outbox;

    @Mock
    private PublishCommandsPort commands;

    /** The timer runs every 10 milliseconds, so a line for each empty run would fill the log. */
    @Test
    void should_do_and_log_nothing_when_outbox_is_empty(CapturedOutput output) {
        RelayOutboxService relay = new RelayOutboxService(
                outbox, commands, new ExchangeSettings(500, Duration.ofMinutes(5), 20_000), CLOCK);
        when(outbox.tryLock()).thenReturn(true);
        when(outbox.findUnpublished(500)).thenReturn(List.of());

        assertThat(relay.execute()).isZero();

        assertThat(output).doesNotContain("outbox rows");
        verifyNoInteractions(commands);
        verify(outbox, never()).markPublished(any(), any());
    }
}
