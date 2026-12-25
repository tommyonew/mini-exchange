package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.domain.ledger.Posting;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Repository;

/** The only writer of the ledger and the balances (section 4.3). */
@Repository
public class LedgerJdbcRepository implements PostLedgerPort {

    @Override
    public void post(List<Posting> postings, Instant at) {
    }
}
