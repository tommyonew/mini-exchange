package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.order.OrderTerms;
import java.util.regex.Pattern;

/** The constructor refuses a clientOrderId with other characters or a wrong length. */
public record PlaceOrderCommand(String clientOrderId, OrderTerms terms) {

    private static final Pattern CLIENT_ORDER_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    public PlaceOrderCommand {
        if (clientOrderId == null || !CLIENT_ORDER_ID.matcher(clientOrderId).matches()) {
            throw new IllegalArgumentException("clientOrderId must have 1 to 64 letters, digits, - or _");
        }
        if (terms == null) {
            throw new IllegalArgumentException("terms are missing");
        }
    }
}
