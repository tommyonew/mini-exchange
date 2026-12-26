package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.CountBacklogPort;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveOrderPort;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

class PlaceOrderServiceTest {

    private final LoadInstrumentPort instruments = mock(LoadInstrumentPort.class);
    private final BacklogGuard backlog = new BacklogGuard(mock(CountBacklogPort.class),
            new ExchangeSettings(500, Duration.ofMinutes(5), 20_000));
    private final SaveOrderPort newOrders = mock(SaveOrderPort.class);
    private final PostLedgerPort ledger = mock(PostLedgerPort.class);
    private final AppendOutboxPort outbox = mock(AppendOutboxPort.class);

    /** The first answer must have the time that a repeat reads from the database. The clock of an IT has no nanos. */
    @Test
    void should_cut_the_time_to_microseconds_when_the_clock_has_nanoseconds() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
        PlaceOrderCommand command = new PlaceOrderCommand("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));
        Instant cut = Instant.parse("2026-12-25T03:00:00.123456Z");
        when(instruments.findPartition("ALFA")).thenReturn(OptionalInt.of(0));
        when(newOrders.insertIfAbsent(any(), any())).thenReturn(Optional.of(123L));

        PlaceOrderResult result = new PlaceOrderService(instruments, backlog, newOrders, mock(LoadOrderPort.class),
                ledger, outbox, clock).execute(command);

        assertThat(result.order().acceptedAt()).isEqualTo(cut);
        verify(newOrders).insertIfAbsent(command, cut);
        verify(ledger).post(anyList(), eq(cut));
        verify(outbox).appendIfAbsent(any(), any(), anyInt(), eq(cut));
    }
}
