package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Matches the orders of one partition by rules M1 to M7 of section 3.2. The same commands give the same result. */
public final class MatchingEngine {

    private final int partitionId;
    private final Map<String, OrderBook> booksBySymbol = new HashMap<>();

    private MatchingEngine(int partitionId) {
        this.partitionId = partitionId;
    }

    public static MatchingEngine restore(int partitionId, List<LiveOrder> liveOrdersBySeq) {
        MatchingEngine engine = new MatchingEngine(partitionId);
        for (LiveOrder live : liveOrdersBySeq) {
            engine.bookOf(live.terms().symbol())
                    .rest(new RestingOrder(live.orderId(), live.terms(), live.filledQuantity(), live.seq()));
        }
        return engine;
    }

    /** The first command gets firstSeq, the next one firstSeq + 1, and so on. */
    public EngineResult apply(List<OrderCommand> commands, long firstSeq) {
        EngineResultBuilder result = new EngineResultBuilder();
        long seq = firstSeq;
        for (OrderCommand command : commands) {
            if (command instanceof OrderCommand.Place place) {
                place(place, seq, result);
            } else {
                cancel(command.orderId(), result);
            }
            seq++;
        }
        return result.build();
    }

    private void place(OrderCommand.Place place, long seq, EngineResultBuilder result) {
        OrderTerms taker = place.terms();
        OrderBook book = bookOf(taker.symbol());
        long filled = 0;
        int fillNo = 0;
        Optional<RestingOrder> match = bestMatch(book, taker);
        while (match.isPresent() && filled < taker.quantity()) {
            RestingOrder maker = match.get();
            if (maker.terms().accountId() == taker.accountId()) {
                // Rule M6. It does not look for a maker behind this one, because that would skip the best price.
                result.addCancel(new RestingOrder(place.orderId(), taker, filled, seq));
                return;
            }
            long quantity = Math.min(taker.quantity() - filled, maker.openQuantity());
            filled = Math.addExact(filled, quantity);
            fillNo++;
            result.addTrade(new Trade(partitionId, seq, fillNo, taker.symbol(), maker.orderId(), place.orderId(),
                    maker.terms().limitPrice(), quantity), taker, maker.terms());
            book.fill(maker, quantity);
            result.addChange(changeOf(maker));
            match = bestMatch(book, taker);
        }
        RestingOrder placed = new RestingOrder(place.orderId(), taker, filled, seq);
        // A full order in the book would stay the best one forever.
        if (placed.openQuantity() > 0) {
            book.rest(placed);
        }
        result.addChange(changeOf(placed));
    }

    /** A cancel has no symbol. An order is in one book at most, so the order of the books does not matter. */
    private void cancel(long orderId, EngineResultBuilder result) {
        for (OrderBook book : booksBySymbol.values()) {
            book.remove(orderId).ifPresent(result::addCancel);
        }
    }

    private OrderBook bookOf(String symbol) {
        return booksBySymbol.computeIfAbsent(symbol, newSymbol -> new OrderBook());
    }

    /** The best order of the other side, if the buyer pays at least what the seller asks. */
    private static Optional<RestingOrder> bestMatch(OrderBook book, OrderTerms taker) {
        return taker.side() == Side.BUY
                ? book.best(Side.SELL).filter(maker -> maker.terms().limitPrice() <= taker.limitPrice())
                : book.best(Side.BUY).filter(maker -> maker.terms().limitPrice() >= taker.limitPrice());
    }

    private static OrderChange changeOf(RestingOrder order) {
        OrderStatus status = OrderStatus.PARTIALLY_FILLED;
        if (order.openQuantity() == 0) {
            status = OrderStatus.FILLED;
        } else if (order.filledQuantity() == 0) {
            status = OrderStatus.OPEN;
        }
        return new OrderChange(order.orderId(), status, order.filledQuantity(), order.seq());
    }
}
