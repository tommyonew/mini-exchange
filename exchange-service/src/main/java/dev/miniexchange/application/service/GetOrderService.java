package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import org.springframework.stereotype.Service;

@Service
public class GetOrderService implements GetOrderUseCase {

    @Override
    public OrderView execute(long orderId) {
        return new OrderView(0, "", null, 0, null, null, null);
    }
}
