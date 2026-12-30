package dev.miniexchange.support;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.order.OrderTerms;
import java.util.concurrent.atomic.AtomicLong;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * The first steps of most integration tests, made through the use cases. Spring finds this class next to the service,
 * so a test asks for it with Autowired and needs no setup of its own. Each other setup
 * would start one more service, with 20 more connections to PostgreSQL.
 */
@Component
@RequiredArgsConstructor
public class ExchangeSteps {

    private final DepositUseCase deposits;
    private final PlaceOrderUseCase orders;
    private final RequestCancelUseCase cancels;

    private final AtomicLong lastDeposit = new AtomicLong();

    /** Opens the account if it is new. Each call is a new deposit with its own id. */
    public void deposit(long accountId, String asset, long amount) {
        Deposit deposit = new Deposit("step-" + lastDeposit.incrementAndGet(), accountId, asset, amount);
        assertThat(deposits.execute(deposit)).as("%s is new", deposit).isTrue();
    }

    public PlaceOrderResult placeOrder(String clientOrderId, OrderTerms terms) {
        return orders.execute(new PlaceOrderCommand(clientOrderId, terms));
    }

    /** Only stores the request. The order changes when the engine has seen it. */
    public CancelOutcome requestCancel(long orderId) {
        return cancels.execute(orderId);
    }
}
