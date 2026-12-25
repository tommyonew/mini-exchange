package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.out.LoadBalancePort;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class BalanceJpaRepository implements LoadBalancePort {

    private final SpringDataBalanceRepository balances;
    private final BalancePersistenceMapper mapper;

    /** Sorted by the name of the asset. */
    @Override
    public List<BalanceView> findByAccountId(long accountId) {
        return balances.findByAccountIdOrderByAsset(accountId).stream().map(mapper::toView).toList();
    }
}
