package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.out.SaveOrderPort;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import dev.miniexchange.domain.order.OrderTerms;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.postgresql.util.PSQLException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class OrderIntakeJdbcRepository implements SaveOrderPort {

    private static final String INSERT_ORDER = """
            INSERT INTO orders (account_id, client_order_id, symbol, side, limit_price, quantity, accepted_at)
            VALUES (:accountId, :clientOrderId, :symbol, :side, :limitPrice, :quantity, :now)
            ON CONFLICT (account_id, client_order_id) DO NOTHING
            RETURNING id;
            """;

    private static final String ACCOUNT_KEY = "fk_orders_account";

    private final NamedParameterJdbcTemplate jdbc;

    /** Waits while another transaction stores the same client order id. */
    @Override
    public Optional<Long> insertIfAbsent(PlaceOrderCommand order, Instant acceptedAt) {
        OrderTerms terms = order.terms();
        Map<String, Object> values = Map.of(
                "accountId", terms.accountId(),
                "clientOrderId", order.clientOrderId(),
                "symbol", terms.symbol(),
                "side", terms.side().name(),
                "limitPrice", terms.limitPrice(),
                "quantity", terms.quantity(),
                "now", Timestamp.from(acceptedAt));
        try {
            return jdbc.queryForList(INSERT_ORDER, values, Long.class).stream().findFirst();
        } catch (DataIntegrityViolationException e) {
            if (isUnknownAccount(e)) {
                throw new AccountNotFoundException("Account " + terms.accountId() + " does not exist");
            }
            throw e;
        }
    }

    private static boolean isUnknownAccount(DataIntegrityViolationException error) {
        return error.getMostSpecificCause() instanceof PSQLException cause
                && cause.getServerErrorMessage() != null
                && ACCOUNT_KEY.equals(cause.getServerErrorMessage().getConstraint());
    }
}
