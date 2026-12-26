package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.BalanceResponse;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/accounts")
@RequiredArgsConstructor
public class AccountPublicController {

    private final GetBalancesUseCase getBalances;
    private final ExchangeWebMapper mapper;

    @GetMapping("/{accountId}/balances")
    public List<BalanceResponse> balances(@PathVariable long accountId) {
        return mapper.toResponses(getBalances.execute(accountId));
    }
}
