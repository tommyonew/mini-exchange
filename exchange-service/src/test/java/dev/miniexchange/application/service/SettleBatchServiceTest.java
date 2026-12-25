package dev.miniexchange.application.service;

import static org.mockito.Mockito.verify;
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
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** How TX-2 calls its ports. SettleBatchIT checks what it stores. */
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
