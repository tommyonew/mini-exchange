package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;

/**
 * Commands for the tests of the engine. Alice buys and Bob sells, always the same symbol. A test that needs something
 * else writes the terms itself. The tests give sequence numbers that do not follow the order ids, so they see when the
 * engine mixes them up.
 */
final class EngineCommands {

    static final long ALICE = 7;
    static final long BOB = 8;

    private EngineCommands() {
    }

    static OrderCommand buy(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(ALICE, "IOTA", Side.BUY, limitPrice, quantity));
    }

    static OrderCommand sell(long orderId, long limitPrice, long quantity) {
        return place(orderId, new OrderTerms(BOB, "IOTA", Side.SELL, limitPrice, quantity));
    }

    static OrderCommand place(long orderId, OrderTerms terms) {
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms);
    }

    static OrderCommand cancel(long orderId) {
        return new OrderCommand.Cancel("CANCEL:" + orderId, orderId);
    }
}
