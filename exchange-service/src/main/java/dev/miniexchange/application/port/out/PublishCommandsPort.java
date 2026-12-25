package dev.miniexchange.application.port.out;

import java.util.List;

public interface PublishCommandsPort {

    /** Returns when Kafka has confirmed all rows. */
    void publish(List<OutboxRow> rows);
}
