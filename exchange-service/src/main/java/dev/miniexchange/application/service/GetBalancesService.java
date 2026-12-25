package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import java.util.List;
import org.springframework.stereotype.Service;

@Service
public class GetBalancesService implements GetBalancesUseCase {

    @Override
    public List<BalanceView> execute(long accountId) {
        return List.of();
    }
}
