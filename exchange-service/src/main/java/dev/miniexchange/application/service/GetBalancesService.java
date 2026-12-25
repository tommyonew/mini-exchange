package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.application.port.out.LoadBalancePort;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class GetBalancesService implements GetBalancesUseCase {

    private final LoadBalancePort balances;

    /** The first deposit opens the account and gives it a balance. So an account without a balance does not exist. */
    @Override
    @Transactional(readOnly = true)
    public List<BalanceView> execute(long accountId) {
        List<BalanceView> found = balances.findByAccountId(accountId);
        if (found.isEmpty()) {
            throw new AccountNotFoundException("Account " + accountId + " does not exist");
        }
        return found;
    }
}
