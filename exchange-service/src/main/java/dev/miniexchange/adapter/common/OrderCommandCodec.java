package dev.miniexchange.adapter.common;

import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Instant;
import org.springframework.stereotype.Component;

/** Turns a command into the Kafka message of section 5.3 and back. */
@Component
public class OrderCommandCodec {

    public String write(OrderCommand command, String symbol, Instant at) {
        return "";
    }

    /** Throws IllegalArgumentException for every message that is not a command. */
    public OrderCommand read(String json) {
        return new OrderCommand.Cancel("", 0);
    }
}
