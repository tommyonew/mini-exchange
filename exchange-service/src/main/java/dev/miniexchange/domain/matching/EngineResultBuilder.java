package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.List;

/** Collects what one batch does, in the order in which it happens. */
final class EngineResultBuilder {

    private final List<OrderChange> orderChanges = new ArrayList<>();
    private final List<Trade> trades = new ArrayList<>();
    private final List<Posting> postings = new ArrayList<>();

    /** Every trade has its own posting, so nobody can add one without the other. */
    void addTrade(Trade trade, OrderTerms taker, OrderTerms maker) {
        trades.add(trade);
        postings.add(taker.side() == Side.BUY
                ? Postings.trade(trade, taker, maker)
                : Postings.trade(trade, maker, taker));
    }

    void addChange(OrderChange change) {
        orderChanges.add(change);
    }

    EngineResult build() {
        return new EngineResult(orderChanges, trades, postings);
    }
}
