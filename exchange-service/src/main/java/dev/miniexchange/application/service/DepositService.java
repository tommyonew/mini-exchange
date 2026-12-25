package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveDepositPort;
import dev.miniexchange.domain.exception.DepositIdReusedException;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Postings;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Section 4.5. */
@Service
@RequiredArgsConstructor
public class DepositService implements DepositUseCase {

    private final SaveDepositPort deposits;
    private final PostLedgerPort ledger;
    private final Clock clock;

    @Override
    @Transactional
    public boolean execute(Deposit deposit) {
        Instant now = clock.instant();
        if (!deposits.insertIfAbsent(deposit, now)) {
            requireSameContent(deposit, deposits.getById(deposit.depositId()));
            return false;
        }
        ledger.post(List.of(Postings.deposit(deposit)), now);
        return true;
    }

    private static void requireSameContent(Deposit repeated, Deposit stored) {
        if (!repeated.equals(stored)) {
            throw new DepositIdReusedException(
                    "Deposit " + stored.depositId() + " is already stored with other content");
        }
    }
}
