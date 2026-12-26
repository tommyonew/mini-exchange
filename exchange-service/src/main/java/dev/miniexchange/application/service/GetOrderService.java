package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.out.LoadOrderPort;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class GetOrderService implements GetOrderUseCase {

    private final LoadOrderPort orders;

    @Override
    @Transactional(readOnly = true)
    public OrderView execute(long orderId) {
        return orders.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException("Order " + orderId + " does not exist"));
    }
}
