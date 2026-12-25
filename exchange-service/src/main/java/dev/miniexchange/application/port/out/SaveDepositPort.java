package dev.miniexchange.application.port.out;

import dev.miniexchange.domain.ledger.Deposit;
import java.time.Instant;

public interface SaveDepositPort {

    /** Returns false when the deposit id is already stored. */
    boolean insertIfAbsent(Deposit deposit, Instant at);

    Deposit getById(String depositId);
}
