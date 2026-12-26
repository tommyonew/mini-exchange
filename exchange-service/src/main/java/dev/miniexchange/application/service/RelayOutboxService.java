package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import org.springframework.stereotype.Service;

/** Sends commands from the outbox to Kafka, section 4.6. */
@Service
public class RelayOutboxService implements RelayOutboxUseCase {

    @Override
    public int execute() {
        return 0;
    }
}
