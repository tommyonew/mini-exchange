package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import org.springframework.stereotype.Service;

@Service
public class PlaceOrderService implements PlaceOrderUseCase {

    @Override
    public PlaceOrderResult execute(PlaceOrderCommand command) {
        return new PlaceOrderResult(new OrderView(0, "", null, 0, null, null, null), false);
    }
}
