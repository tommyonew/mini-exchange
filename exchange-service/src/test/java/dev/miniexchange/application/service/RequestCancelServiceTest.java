package dev.miniexchange.application.service;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

class RequestCancelServiceTest {

    private final LoadOrderPort orders = mock(LoadOrderPort.class);
    private final LoadInstrumentPort instruments = mock(LoadInstrumentPort.class);
    private final AppendOutboxPort outbox = mock(AppendOutboxPort.class);

    /** Otherwise the message has nanoseconds that the row does not have. The clock of an IT has none. */
    @Test
    void should_cut_the_time_to_microseconds_when_the_clock_has_nanoseconds() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
        when(orders.findById(123)).thenReturn(Optional.of(new OrderView(123, "a-1",
                new OrderTerms(7, "GAMA", Side.BUY, 9_100, 100), 0, OrderStatus.OPEN,
                Instant.parse("2026-12-25T02:00:00Z"), Instant.parse("2026-12-25T02:00:01Z"))));
        when(instruments.findPartition("GAMA")).thenReturn(OptionalInt.of(1));

        new RequestCancelService(orders, instruments, outbox, clock).execute(123);

        verify(outbox).appendIfAbsent(new OrderCommand.Cancel("CANCEL:123", 123), "GAMA", 1,
                Instant.parse("2026-12-25T03:00:00.123456Z"));
    }
}
