package dev.miniexchange.adapter.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.miniexchange.api.OrderCommandEvent;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.io.UncheckedIOException;
import java.time.DateTimeException;
import java.time.Instant;
import org.springframework.stereotype.Component;

/** Turns a command into the Kafka message of section 5.3 and back. */
@Component
public class OrderCommandCodec {

    private static final String ORDER_PLACED = "ORDER_PLACED";
    private static final String CANCEL_REQUESTED = "CANCEL_REQUESTED";
    private static final String SOURCE = "exchange-intake";
    private static final int VERSION = 1;

    /** Not the mapper of Spring: a setting of the HTTP API must not change the messages in the outbox. */
    private static final ObjectMapper JSON = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    public String write(OrderCommand command, String symbol, Instant at) {
        try {
            return JSON.writeValueAsString(toEvent(command, symbol, at));
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Throws IllegalArgumentException for every message that cannot be turned into a command. It looks at each field
     * itself, because Jackson would turn a wrong type into the right one and say nothing.
     */
    public OrderCommand read(String json) {
        JsonNode event = parse(json);
        requireVersion(event);
        requireTime(event);
        text(event, "source");
        text(event, "symbol");
        return switch (text(event, "eventType")) {
            case ORDER_PLACED -> new OrderCommand.Place(eventId(event, "PLACE:"), orderId(event), terms(event));
            case CANCEL_REQUESTED -> new OrderCommand.Cancel(eventId(event, "CANCEL:"), orderId(event));
            default -> throw new IllegalArgumentException("eventType is unknown");
        };
    }

    private static OrderCommandEvent toEvent(OrderCommand command, String symbol, Instant at) {
        if (command instanceof OrderCommand.Place place) {
            OrderTerms terms = place.terms();
            return new OrderCommandEvent(place.eventId(), ORDER_PLACED, SOURCE, at, VERSION, place.orderId(), symbol,
                    terms.accountId(), OrderSide.valueOf(terms.side().name()), terms.limitPrice(), terms.quantity());
        }
        return new OrderCommandEvent(command.eventId(), CANCEL_REQUESTED, SOURCE, at, VERSION, command.orderId(),
                symbol, null, null, null, null);
    }

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("The message is not JSON", e);
        }
    }

    private static void requireVersion(JsonNode event) {
        if (number(event, "version") != VERSION) {
            throw new IllegalArgumentException("version is unknown");
        }
    }

    private static void requireTime(JsonNode event) {
        try {
            Instant.parse(text(event, "timestamp"));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("timestamp is not a time", e);
        }
    }

    /** The event id is the key against duplicates, so it must belong to this order. */
    private static String eventId(JsonNode event, String prefix) {
        String eventId = text(event, "eventId");
        if (!eventId.equals(prefix + orderId(event))) {
            throw new IllegalArgumentException("eventId does not fit eventType and orderId");
        }
        return eventId;
    }

    private static long orderId(JsonNode event) {
        return number(event, "orderId");
    }

    /** The constructor of OrderTerms checks the ranges. */
    private static OrderTerms terms(JsonNode event) {
        return new OrderTerms(number(event, "accountId"), text(event, "symbol"), Side.valueOf(text(event, "side")),
                number(event, "limitPrice"), number(event, "quantity"));
    }

    private static String text(JsonNode event, String field) {
        JsonNode value = event.path(field);
        if (!value.isTextual()) {
            throw new IllegalArgumentException(field + " is missing or not a text");
        }
        return value.textValue();
    }

    private static long number(JsonNode event, String field) {
        JsonNode value = event.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException(field + " is missing or not a whole number");
        }
        return value.longValue();
    }
}
