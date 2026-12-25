package dev.miniexchange.api;

/** The numbers are objects, so that a missing field is null and not zero. */
public record PlaceOrderRequest(Long accountId, String clientOrderId, String symbol, OrderSide side,
                                Long limitPrice, Long quantity) {
}
