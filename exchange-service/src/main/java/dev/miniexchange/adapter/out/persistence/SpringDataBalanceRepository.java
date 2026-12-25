package dev.miniexchange.adapter.out.persistence;

import java.util.List;
import org.springframework.data.repository.Repository;

/** A plain Repository has no method that writes. */
interface SpringDataBalanceRepository extends Repository<BalanceEntity, BalanceId> {

    List<BalanceEntity> findByAccountIdOrderByAsset(long accountId);
}
