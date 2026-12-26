package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.application.port.out.AppendOutboxPort;
import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.domain.matching.OrderCommand;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Section 4.4. It only stores the request. The order and its hold stay as they are until the engine has seen it. */
@Slf4j
@Service
@RequiredArgsConstructor
public class RequestCancelService implements RequestCancelUseCase {

    private final LoadOrderPort orders;
    private final LoadInstrumentPort instruments;
    private final AppendOutboxPort outbox;
    private final Clock clock;

    @Override
    @Transactional
    public CancelOutcome execute(long orderId) {
        OrderView order = orders.findById(orderId).orElseThrow();
        String symbol = order.terms().symbol();
        int partitionId = instruments.findPartition(symbol).orElseThrow();
        // PostgreSQL keeps microseconds, and the driver would round instead of cut.
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        outbox.appendIfAbsent(new OrderCommand.Cancel("CANCEL:" + orderId, orderId), symbol, partitionId, now);
        log.info("A cancel of order {} of account {} is requested", orderId, order.terms().accountId());
        return CancelOutcome.STORED;
    }
}
