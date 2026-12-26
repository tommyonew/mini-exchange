package dev.miniexchange.proof.drill;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.PlaceOrderRequest;
import java.util.List;
import java.util.Optional;

/**
 * What the clients sent and what they were told, section 6.2. A request is written before it goes out, and its reply
 * after it came. Many threads write at the same time.
 */
public final class ClientJournal {

    public sealed interface Request permits Place, Cancel {

        /** The order that the request is about. */
        PlaceOrderRequest order();
    }

    public record Place(PlaceOrderRequest order) implements Request {
    }

    /** The client knows the order id from the reply to its order. */
    public record Cancel(PlaceOrderRequest order, long orderId) implements Request {
    }

    /** The meaning of a reply, section 5.2. */
    public sealed interface Reply permits Stored, Refused, Unknown {
    }

    /** 200, 201 or 202. */
    public record Stored(OrderResponse order) implements Reply {
    }

    /** A 4xx or 503: this request stored nothing. The same order can still be accepted later. */
    public record Refused(int status, String code) implements Reply {
    }

    /** Everything else, also no reply at all. Nobody can tell what is stored. */
    public record Unknown(String reason) implements Reply {
    }

    /** The reply is empty as long as the request is under way. */
    public record Exchange(Request request, Optional<Reply> reply) {
    }

    /** Returns the number under which the reply is written. */
    public int write(Request request) {
        return 0;
    }

    public void write(int number, Reply reply) {
    }

    /** All requests in the order in which they were written. */
    public List<Exchange> exchanges() {
        return List.of();
    }
}
