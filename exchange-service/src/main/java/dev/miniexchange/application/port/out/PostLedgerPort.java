package dev.miniexchange.application.port.out;

import dev.miniexchange.domain.ledger.Posting;
import java.time.Instant;
import java.util.List;

public interface PostLedgerPort {

    /** Throws InsufficientFundsException when a balance would go below zero. */
    void post(List<Posting> postings, Instant at);
}
