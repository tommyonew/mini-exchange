package dev.miniexchange.application.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveDepositPort;
import dev.miniexchange.domain.ledger.Deposit;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class DepositServiceTest {

    private final SaveDepositPort deposits = mock(SaveDepositPort.class);
    private final PostLedgerPort ledger = mock(PostLedgerPort.class);

    /** The driver rounds the nanoseconds up here. The clock of the integration tests never has any. */
    @Test
    void should_cut_the_time_to_microseconds_when_the_clock_has_nanoseconds() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
        Deposit deposit = new Deposit("d-1", 7, "IDR", 1_000_000);
        Instant cut = Instant.parse("2026-12-25T03:00:00.123456Z");
        when(deposits.insertIfAbsent(any(), any())).thenReturn(true);

        new DepositService(mock(LoadInstrumentPort.class), deposits, ledger, clock).execute(deposit);

        verify(deposits).insertIfAbsent(deposit, cut);
        verify(ledger).post(anyList(), eq(cut));
    }
}
