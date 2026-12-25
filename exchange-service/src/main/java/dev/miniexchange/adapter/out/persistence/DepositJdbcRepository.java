package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.SaveDepositPort;
import dev.miniexchange.domain.ledger.Deposit;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class DepositJdbcRepository implements SaveDepositPort {

    private static final String INSERT_ACCOUNT = """
            INSERT INTO account (id, created_at) VALUES (:accountId, :now) ON CONFLICT DO NOTHING;
            """;

    private static final String INSERT_DEPOSIT = """
            INSERT INTO deposit (deposit_id, account_id, asset, amount, created_at)
            VALUES (:depositId, :accountId, :asset, :amount, :now)
            ON CONFLICT (deposit_id) DO NOTHING;
            """;

    private static final String FIND_DEPOSIT = """
            SELECT deposit_id, account_id, asset, amount FROM deposit WHERE deposit_id = :depositId;
            """;

    private final NamedParameterJdbcTemplate jdbc;

    /** The account comes first, because the deposit refers to it. */
    @Override
    public boolean insertIfAbsent(Deposit deposit, Instant at) {
        Map<String, Object> values = Map.of(
                "depositId", deposit.depositId(),
                "accountId", deposit.accountId(),
                "asset", deposit.asset(),
                "amount", deposit.amount(),
                "now", Timestamp.from(at));
        jdbc.update(INSERT_ACCOUNT, values);
        return jdbc.update(INSERT_DEPOSIT, values) == 1;
    }

    @Override
    public Deposit getById(String depositId) {
        return jdbc.queryForObject(FIND_DEPOSIT, Map.of("depositId", depositId),
                (deposit, rowNumber) -> toDeposit(deposit));
    }

    private static Deposit toDeposit(ResultSet deposit) throws SQLException {
        return new Deposit(deposit.getString("deposit_id"), deposit.getLong("account_id"), deposit.getString("asset"),
                deposit.getLong("amount"));
    }
}
