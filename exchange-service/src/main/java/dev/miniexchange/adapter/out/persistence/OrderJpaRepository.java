package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.out.LoadOrderPort;
import java.util.Optional;
import org.springframework.stereotype.Repository;

@Repository
public class OrderJpaRepository implements LoadOrderPort {

    @Override
    public Optional<OrderView> findById(long orderId) {
        return Optional.empty();
    }

    @Override
    public Optional<OrderView> findByClientOrderId(long accountId, String clientOrderId) {
        return Optional.empty();
    }
}
