package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.BalanceResponse;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import jakarta.validation.constraints.Min;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/api/v1/accounts", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class AccountPublicController {

    private final GetBalancesUseCase getBalances;
    private final ExchangeWebMapper mapper;

    /** Account 0 is EXTERNAL and belongs to no client. */
    @GetMapping("/{accountId}/balances")
    public List<BalanceResponse> balances(@PathVariable @Min(1) long accountId) {
        return mapper.toResponses(getBalances.execute(accountId));
    }
}
