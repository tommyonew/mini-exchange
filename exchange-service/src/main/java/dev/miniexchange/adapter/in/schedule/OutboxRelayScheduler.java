package dev.miniexchange.adapter.in.schedule;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.service.ExchangeSettings;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Runs the relay of section 4.6 at every tick. After an error, Spring logs it once and the next tick tries again. */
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

    /** Counts after each batch, because the batches before an error are already committed. */
    @Scheduled(initialDelayString = "${exchange.relay.tick}", fixedDelayString = "${exchange.relay.tick}")
    public void sendCommands() {
        int commands;
        do {
            commands = relay.execute();
            sent.increment(commands);
        } while (commands == settings.relayBatchSize());
    }
}
