package dev.miniexchange.application.port.out;

import dev.miniexchange.application.port.in.BalanceView;
import java.util.List;

public interface LoadBalancePort {

    List<BalanceView> findByAccountId(long accountId);
}
