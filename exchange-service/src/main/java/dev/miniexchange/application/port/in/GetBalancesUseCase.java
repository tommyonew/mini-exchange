package dev.miniexchange.application.port.in;

import java.util.List;

public interface GetBalancesUseCase {

    List<BalanceView> execute(long accountId);
}
