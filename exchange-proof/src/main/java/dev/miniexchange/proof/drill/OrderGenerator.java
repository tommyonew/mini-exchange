package dev.miniexchange.proof.drill;

import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import java.util.List;

/** The random orders of one client. The same seed and client give the same steps, whatever the service answers. */
public final class OrderGenerator {

    /** Place this order, or cancel it. The order of a cancel or of a repeat was given in an earlier step. */
    public record Step(PlaceOrderRequest order, boolean cancel) {
    }

    public OrderGenerator(long seed, int client) {
    }

    /** What the accounts need before the first order. */
    public static List<DepositRequest> deposits() {
        return List.of();
    }

    public Step next() {
        return new Step(new PlaceOrderRequest(1L, "", "", OrderSide.BUY, 1L, 1L), false);
    }
}
