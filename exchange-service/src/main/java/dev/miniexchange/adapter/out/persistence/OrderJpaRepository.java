package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.out.LoadOrderPort;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class OrderJpaRepository implements LoadOrderPort {

    private final SpringDataOrderRepository orders;
    private final OrderPersistenceMapper mapper;

    @Override
    public Optional<OrderView> findById(long orderId) {
        return orders.findById(orderId).map(mapper::toView);
    }

    @Override
    public Optional<OrderView> findByClientOrderId(long accountId, String clientOrderId) {
        return orders.findByAccountIdAndClientOrderId(accountId, clientOrderId).map(mapper::toView);
    }
}
