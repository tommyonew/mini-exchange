package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.application.port.out.PostLedgerPort;
import dev.miniexchange.application.port.out.SaveOrderPort;
import dev.miniexchange.domain.exception.ClientOrderIdReusedException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** TX-1 of section 4.2. No error is caught inside the transaction. So a refused order leaves nothing behind. */
@Slf4j
@Service
@RequiredArgsConstructor
public class PlaceOrderService implements PlaceOrderUseCase {

    private final LoadInstrumentPort instruments;
    private final BacklogGuard backlog;
    private final SaveOrderPort newOrders;
    private final LoadOrderPort storedOrders;
    private final PostLedgerPort ledger;
    private final AppendOutboxPort outbox;
    private final Clock clock;

    @Override
    @Transactional
    public PlaceOrderResult execute(PlaceOrderCommand command) {
        int partitionId = instruments.findPartition(command.terms().symbol())
                .orElseThrow(() -> new SymbolNotFoundException("The symbol is unknown"));
        // PostgreSQL keeps microseconds, and the driver would round instead of cut.
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        Optional<Long> newOrderId = newOrders.insertIfAbsent(command, now);
        if (newOrderId.isEmpty()) {
            return new PlaceOrderResult(findRepeated(command), false);
        }
        return new PlaceOrderResult(accept(newOrderId.get(), command, partitionId, now), true);
    }

    /** Holds the funds and stores the command for the engine. */
    private OrderView accept(long orderId, PlaceOrderCommand command, int partitionId, Instant now) {
        OrderTerms terms = command.terms();
        ledger.post(List.of(Postings.hold(orderId, terms)), now);
        outbox.appendIfAbsent(new OrderCommand.Place("PLACE:" + orderId, orderId, terms), terms.symbol(), partitionId,
                now);
        log.info("Order {} of account {} with client id {} is accepted: {} {} {} at {}", orderId, terms.accountId(),
                command.clientOrderId(), terms.side(), terms.quantity(), terms.symbol(), terms.limitPrice());
        return new OrderView(orderId, command.clientOrderId(), terms, 0, OrderStatus.ACCEPTED, now, null);
    }

    /** The insert found the client order id, so the order is there. The engine may have changed it since then. */
    private OrderView findRepeated(PlaceOrderCommand command) {
        OrderView stored = storedOrders.findByClientOrderId(command.terms().accountId(), command.clientOrderId())
                .orElseThrow();
        if (!stored.terms().equals(command.terms())) {
            throw new ClientOrderIdReusedException(
                    "Client order id " + stored.clientOrderId() + " is already stored with other terms");
        }
        return stored;
    }
}
