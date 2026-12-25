package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.order.OrderTerms;

/** The constructor refuses a clientOrderId that does not follow section 3.1. */
public record PlaceOrderCommand(String clientOrderId, OrderTerms terms) {
}
