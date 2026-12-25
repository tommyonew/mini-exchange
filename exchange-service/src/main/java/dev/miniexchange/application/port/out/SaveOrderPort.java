package dev.miniexchange.application.port.out;

import dev.miniexchange.application.port.in.PlaceOrderCommand;
import java.time.Instant;
import java.util.Optional;

public interface SaveOrderPort {

    /** Returns the new order id, or nothing when the client order id is already stored. */
    Optional<Long> insertIfAbsent(PlaceOrderCommand order, Instant acceptedAt);
}
