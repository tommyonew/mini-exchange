package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.service.ExchangeSettings;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Starts the relay of section 4.6. */
@Component
public class OutboxRelayScheduler {

    private final RelayOutboxUseCase relay;
    private final ExchangeSettings settings;
    private final Counter sent;

    public OutboxRelayScheduler(RelayOutboxUseCase relay, ExchangeSettings settings, MeterRegistry meters) {
        this.relay = relay;
        this.settings = settings;
        this.sent = meters.counter("exchange.relay.sent");
    }

    public void sendCommands() {
    }
}
