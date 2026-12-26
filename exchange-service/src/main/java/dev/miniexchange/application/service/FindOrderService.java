package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import org.springframework.stereotype.Service;

@Service
public class FindOrderService implements FindOrderUseCase {

    @Override
    public OrderView execute(long accountId, String clientOrderId) {
        return new OrderView(0, "", null, 0, null, null, null);
    }
}
