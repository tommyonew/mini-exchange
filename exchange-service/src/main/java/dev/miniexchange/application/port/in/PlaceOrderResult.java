package dev.miniexchange.application.port.in;

/** created is false when the same request was already stored. */
public record PlaceOrderResult(OrderView order, boolean created) {
}
