package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.order.Trade;
import java.util.List;

/** orderChanges has one entry for each touched order: its last state in this batch. */
public record EngineResult(List<OrderChange> orderChanges, List<Trade> trades, List<Posting> postings) {

    public EngineResult {
        orderChanges = List.copyOf(orderChanges);
        trades = List.copyOf(trades);
        postings = List.copyOf(postings);
    }
}
