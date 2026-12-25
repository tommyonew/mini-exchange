package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.List;
import java.util.Optional;

/** Matches the orders of one partition by rules M1 to M5 of section 3.2. */
public final class MatchingEngine {

    private final int partitionId;
    private final OrderBook book = new OrderBook();

    private MatchingEngine(int partitionId) {
        this.partitionId = partitionId;
    }

    public static MatchingEngine restore(int partitionId, List<LiveOrder> liveOrdersBySeq) {
        return new MatchingEngine(partitionId);
    }

    /** The first command gets firstSeq, the next one firstSeq + 1, and so on. */
    public EngineResult apply(List<OrderCommand> commands, long firstSeq) {
        EngineResultBuilder result = new EngineResultBuilder();
        long seq = firstSeq;
        for (OrderCommand command : commands) {
            if (!(command instanceof OrderCommand.Place place)) {
                throw new UnsupportedOperationException("the engine places orders only, not " + command);
            }
            place(place, seq, result);
            seq++;
        }
        return result.build();
    }

    private void place(OrderCommand.Place place, long seq, EngineResultBuilder result) {
        OrderTerms taker = place.terms();
        long filled = 0;
        int fillNo = 0;
        Optional<RestingOrder> match = bestMatch(taker);
        while (match.isPresent() && filled < taker.quantity()) {
            RestingOrder maker = match.get();
            long quantity = Math.min(taker.quantity() - filled, maker.openQuantity());
            filled += quantity;
            fillNo++;
            result.addTrade(new Trade(partitionId, seq, fillNo, taker.symbol(), maker.orderId(), place.orderId(),
                    maker.terms().limitPrice(), quantity), taker, maker.terms());
            book.fill(maker, quantity);
            result.addChange(changeOf(maker));
            match = bestMatch(taker);
        }
        RestingOrder rest = new RestingOrder(place.orderId(), taker, filled, seq);
        if (rest.openQuantity() > 0) {
            book.rest(rest);
        }
        result.addChange(changeOf(rest));
    }

    /** The best order of the other side, if the buyer pays at least what the seller asks. */
    private Optional<RestingOrder> bestMatch(OrderTerms taker) {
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
