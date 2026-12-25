package dev.miniexchange.application.port.out;

import dev.miniexchange.application.port.in.OrderView;
import java.util.Optional;

public interface LoadOrderPort {

    Optional<OrderView> findById(long orderId);

    Optional<OrderView> findByClientOrderId(long accountId, String clientOrderId);
}
