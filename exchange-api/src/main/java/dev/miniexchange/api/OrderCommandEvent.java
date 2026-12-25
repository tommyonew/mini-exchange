package dev.miniexchange.api;

import java.time.Instant;

/**
 * The Kafka message of section 5.3. The event type is ORDER_PLACED or CANCEL_REQUESTED. A cancel leaves out the last
 * four fields. The numbers are objects, so that a missing field is null and not zero.
 */
public record OrderCommandEvent(String eventId, String eventType, String source, Instant timestamp, Integer version,
                                Long orderId, String symbol, Long accountId, OrderSide side, Long limitPrice,
                                Long quantity) {
}
