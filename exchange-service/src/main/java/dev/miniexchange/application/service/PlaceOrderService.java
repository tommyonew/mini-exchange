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
import dev.miniexchange.domain.exception.BacklogFullException;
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

/** Stores order, hold and command in one transaction. No error is caught in it, so a refused order leaves nothing. */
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
        if (backlog.isFull()) {
            OrderView repeated = findRepeated(command).orElseThrow(() -> new BacklogFullException(
                    "Too many orders wait for the engine. Send this order again later"));
            return new PlaceOrderResult(repeated, false);
        }
        // PostgreSQL keeps microseconds, and the driver would round instead of cut.
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        Optional<Long> newOrderId = newOrders.insertIfAbsent(command, now);
        if (newOrderId.isEmpty()) {
            // The insert found the client order id, so the order is there.
            return new PlaceOrderResult(findRepeated(command).orElseThrow(), false);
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

    /** The stored order of an earlier request with the same id. The engine may have changed it since then. */
    private Optional<OrderView> findRepeated(PlaceOrderCommand command) {
        Optional<OrderView> stored =
                storedOrders.findByClientOrderId(command.terms().accountId(), command.clientOrderId());
        if (stored.isPresent() && !stored.get().terms().equals(command.terms())) {
            throw new ClientOrderIdReusedException(
                    "Client order id " + command.clientOrderId() + " is already stored with other terms");
        }
        return stored;
    }
}
