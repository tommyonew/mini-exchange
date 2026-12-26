package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class FindOrderService implements FindOrderUseCase {

    private final LoadOrderPort orders;

    /** The answer is the same when the order belongs to another account. So it tells nothing about that account. */
    @Override
    @Transactional(readOnly = true)
    public OrderView execute(long accountId, String clientOrderId) {
        return orders.findByClientOrderId(accountId, clientOrderId)
                .orElseThrow(() -> new OrderNotFoundException(
                        "Account " + accountId + " has no order with this client order id"));
    }
}
