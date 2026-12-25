package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.ledger.Deposit;

/** Returns true when the deposit is new. */
public interface DepositUseCase {

    boolean execute(Deposit deposit);
}
