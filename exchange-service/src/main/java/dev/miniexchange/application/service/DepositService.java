package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.ledger.Deposit;
import org.springframework.stereotype.Service;

/** Section 4.5. */
@Service
public class DepositService implements DepositUseCase {

    @Override
    public boolean execute(Deposit deposit) {
        return false;
    }
}
