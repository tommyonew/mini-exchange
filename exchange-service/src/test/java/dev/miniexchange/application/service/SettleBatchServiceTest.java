package dev.miniexchange.application.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.out.EngineJournalPort;
import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** How the engine transaction calls its ports. SettleBatchIT checks what it stores. */
@ExtendWith(MockitoExtension.class)
class SettleBatchServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-25T09:00:00.123456789Z");

    @Mock
    private EnginePartitionPort partitions;

    @Mock
    private EngineJournalPort journal;

    @Mock
    private PostLedgerPort ledger;

    private SettleBatchService service;

    /** Partition 0 has the epoch 5, and 40 is the last number that it gave to a command. */
    @BeforeEach
    void holdThePartition() {
        service = new SettleBatchService(partitions, journal, ledger, Clock.fixed(NOW, ZoneOffset.UTC));
        when(partitions.lock(0, 5)).thenReturn(OptionalLong.of(40));
    }

    /** Without the places, the filter takes every cancel of a later batch for one that came too early. */
    @Test
    void should_ask_for_the_place_of_every_cancel() {
        settle(place(1, Side.SELL, 100), cancel(2), cancel(1), cancel(3));

        verify(journal).findProcessed(Set.of("PLACE:1", "PLACE:2", "PLACE:3", "CANCEL:1", "CANCEL:2", "CANCEL:3"));
    }

    /** The ledger gets both trades in one call, because it locks the balances in order only inside one call. */
    @Test
    void should_run_the_steps_in_the_order_of_the_spec() {
        settle(place(1, Side.SELL, 60), place(2, Side.SELL, 40), place(3, Side.BUY, 100));

        InOrder steps = inOrder(partitions, journal, ledger);
        steps.verify(partitions).lock(0, 5);
        steps.verify(journal).findProcessed(anySet());
        steps.verify(journal).saveProcessed(eq(0), eq(List.of("PLACE:1", "PLACE:2", "PLACE:3")), eq(41L), any());
        steps.verify(journal).saveOrderChanges(argThat(changes -> changes.size() == 3), any());
        steps.verify(journal).saveTrades(argThat(trades -> trades.size() == 2), any());
        steps.verify(ledger).post(argThat(postings -> postings.size() == 2), any());
        steps.verify(partitions).advanceSequence(0, 43);
        verifyNoMoreInteractions(partitions, journal, ledger);
    }

    @Test
    void should_save_no_trade_and_no_posting_when_order_only_rests() {
        settle(place(1, Side.SELL, 100));

        verify(journal).findProcessed(anySet());
        verify(journal).saveProcessed(eq(0), eq(List.of("PLACE:1")), eq(41L), any());
        verify(journal).saveOrderChanges(argThat(changes -> changes.size() == 1), any());
        verifyNoMoreInteractions(journal);
        verifyNoInteractions(ledger);
    }

    @Test
    void should_save_nothing_when_no_command_is_left() {
        when(journal.findProcessed(Set.of("PLACE:1"))).thenReturn(Set.of("PLACE:1"));

        settle(place(1, Side.SELL, 100));

        verify(partitions).lock(0, 5);
        verify(journal).findProcessed(anySet());
        verifyNoMoreInteractions(partitions, journal, ledger);
    }

    /** The driver would round .123456789 up to .123457. */
    @Test
    void should_cut_the_time_to_microseconds() {
        settle(place(1, Side.SELL, 100), place(2, Side.BUY, 100));

        Instant cut = Instant.parse("2026-12-25T09:00:00.123456Z");
        verify(journal).saveProcessed(anyInt(), any(), anyLong(), eq(cut));
        verify(journal).saveOrderChanges(any(), eq(cut));
        verify(journal).saveTrades(any(), eq(cut));
        verify(ledger).post(any(), eq(cut));
    }

    private void settle(OrderCommand... commands) {
        service.execute(new SettleBatchCommand(0, 5, List.of(commands), MatchingEngine.restore(0, List.of())));
    }

    private static OrderCommand place(long orderId, Side side, long quantity) {
        long accountId = side == Side.BUY ? 7 : 8;
        return new OrderCommand.Place("PLACE:" + orderId, orderId,
                new OrderTerms(accountId, "ALFA", side, 9_000, quantity));
    }

    private static OrderCommand cancel(long orderId) {
        return new OrderCommand.Cancel("CANCEL:" + orderId, orderId);
    }
}
