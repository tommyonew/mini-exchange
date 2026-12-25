package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Collects what one batch does. The order changes have the order of the first touch, so a result never varies. */
final class EngineResultBuilder {

    private final Map<Long, OrderChange> lastChanges = new LinkedHashMap<>();
    private final List<Trade> trades = new ArrayList<>();
    private final List<Posting> postings = new ArrayList<>();

    /** Every trade has its own posting, so nobody can add one without the other. */
    void addTrade(Trade trade, OrderTerms taker, OrderTerms maker) {
        trades.add(trade);
        postings.add(taker.side() == Side.BUY
                ? Postings.trade(trade, taker, maker)
                : Postings.trade(trade, maker, taker));
    }

    /** A cancelled order always gives back the hold of its open rest, so nobody can add one without the other. */
    void addCancel(RestingOrder order) {
        addChange(new OrderChange(order.orderId(), OrderStatus.CANCELLED, order.filledQuantity(), order.seq()));
        postings.add(Postings.release(order.orderId(), order.terms(), order.openQuantity()));
    }

    /** A later change of the same order replaces the earlier one. */
    void addChange(OrderChange change) {
        lastChanges.put(change.orderId(), change);
    }

    EngineResult build() {
        return new EngineResult(List.copyOf(lastChanges.values()), trades, postings);
    }
}
