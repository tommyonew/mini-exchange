package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.CountBacklogPort;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveOrderPort;
import dev.miniexchange.domain.exception.BacklogFullException;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the check of the backlog costs. A request reaches the database only through these ports. */
class PlaceOrderBacklogTest {

    private static final Instant NOW = Instant.parse("2026-12-25T03:00:00.123456Z");
    private static final PlaceOrderCommand COMMAND =
            new PlaceOrderCommand("a-1", new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100));

    private final CountBacklogPort waiting = mock(CountBacklogPort.class);
    private final LoadInstrumentPort instruments = mock(LoadInstrumentPort.class);
    private final SaveOrderPort newOrders = mock(SaveOrderPort.class);
    private final LoadOrderPort storedOrders = mock(LoadOrderPort.class);
    private final PostLedgerPort ledger = mock(PostLedgerPort.class);
    private final AppendOutboxPort outbox = mock(AppendOutboxPort.class);

    private final BacklogGuard backlog =
            new BacklogGuard(waiting, new ExchangeSettings(500, Duration.ofMinutes(5), 20_000));
    private final PlaceOrderService service = new PlaceOrderService(instruments, backlog, newOrders, storedOrders,
            ledger, outbox, Clock.fixed(NOW, ZoneOffset.UTC));

    @BeforeEach
    void knowTheSymbol() {
        when(instruments.findPartition("ALFA")).thenReturn(OptionalInt.of(0));
    }

    @Test
    void should_read_once_more_when_backlog_is_full() {
        countOnce(20_000);
        when(storedOrders.findByClientOrderId(7, "a-1")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.execute(COMMAND)).isInstanceOf(BacklogFullException.class);

        assertThatOneMoreReadWasMade();
    }

    @Test
    void should_read_once_more_when_backlog_is_full_and_the_order_repeats() {
        OrderView stored = new OrderView(123, "a-1", COMMAND.terms(), 0, OrderStatus.ACCEPTED, NOW, null);
        countOnce(20_000);
        when(storedOrders.findByClientOrderId(7, "a-1")).thenReturn(Optional.of(stored));

        assertThat(service.execute(COMMAND)).isEqualTo(new PlaceOrderResult(stored, false));

        assertThatOneMoreReadWasMade();
    }

    @Test
    void should_read_nothing_more_when_backlog_is_normal() {
        countOnce(19_999);
        when(newOrders.insertIfAbsent(any(), any())).thenReturn(Optional.of(123L));

        assertThat(service.execute(COMMAND).created()).isTrue();

        verify(instruments).findPartition("ALFA");
        verifyNoInteractions(storedOrders);
        verify(waiting).countWaiting();
        verifyNoMoreInteractions(instruments, waiting);
    }

    /** What the timer does. A second count would come from the request. */
    private void countOnce(long orders) {
        when(waiting.countWaiting()).thenReturn(orders);
        backlog.recount();
    }

    private void assertThatOneMoreReadWasMade() {
        verify(instruments).findPartition("ALFA");
        verify(storedOrders).findByClientOrderId(7, "a-1");
        verify(waiting).countWaiting();
        verifyNoMoreInteractions(instruments, storedOrders, waiting);
        verifyNoInteractions(newOrders, ledger, outbox);
    }
}
