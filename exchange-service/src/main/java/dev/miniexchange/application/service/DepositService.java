package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveDepositPort;
import dev.miniexchange.domain.exception.DepositIdReusedException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Postings;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Section 4.5. No error is caught inside the transaction. So a failed deposit leaves no account and no deposit row. */
@Slf4j
@Service
@RequiredArgsConstructor
public class DepositService implements DepositUseCase {

    private static final String CASH = "IDR";

    private final LoadInstrumentPort instruments;
    private final SaveDepositPort deposits;
    private final PostLedgerPort ledger;
    private final Clock clock;

    @Override
    @Transactional
    public boolean execute(Deposit deposit) {
        requireKnownAsset(deposit.asset());
        // PostgreSQL keeps microseconds, and the driver would round instead of cut.
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        if (!deposits.insertIfAbsent(deposit, now)) {
            requireSameContent(deposit, deposits.getById(deposit.depositId()));
            return false;
        }
        ledger.post(List.of(Postings.deposit(deposit)), now);
        log.info("Deposit {} adds {} {} to account {}",
                deposit.depositId(), deposit.amount(), deposit.asset(), deposit.accountId());
        return true;
    }

    private void requireKnownAsset(String asset) {
        if (!asset.equals(CASH) && instruments.findPartition(asset).isEmpty()) {
            throw new SymbolNotFoundException("The asset is neither IDR nor a known symbol");
        }
    }

    private static void requireSameContent(Deposit repeated, Deposit stored) {
        if (!repeated.equals(stored)) {
            throw new DepositIdReusedException(
                    "Deposit " + stored.depositId() + " is already stored with other content");
        }
    }
}
