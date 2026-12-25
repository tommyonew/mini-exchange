package dev.miniexchange.adapter.out.persistence;

import java.util.Optional;
import org.springframework.data.repository.Repository;

/** A plain Repository has no method that writes. */
interface SpringDataOrderRepository extends Repository<OrderEntity, Long> {

    Optional<OrderEntity> findById(long id);

    Optional<OrderEntity> findByAccountIdAndClientOrderId(long accountId, String clientOrderId);
}
