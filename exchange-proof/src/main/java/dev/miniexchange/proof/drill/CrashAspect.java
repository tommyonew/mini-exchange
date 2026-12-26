package dev.miniexchange.proof.drill;

import dev.miniexchange.application.port.in.PlaceOrderResult;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Ends the process at one crash point of section 6.3. Two settings choose the point and the number of the call. Without
 * them, there is no aspect.
 *
 * <p>It must not be a component: the scan of ExchangeApplication would find it in every integration test of this
 * module. Only DrillApplication adds it.
 *
 * <p>Its order puts it outside of the transaction of the method that it wraps (trap T14). With this order, Spring
 * supports only Around: the other kinds of advice need an interceptor that comes later.
 */
@Slf4j
@Aspect
@Order(Ordered.HIGHEST_PRECEDENCE)
@ConditionalOnProperty("drill.crash.point")
public class CrashAspect {

    static final int EXIT_CODE = 137;

    /** Stands in the log between the call that dies and its open rows. */
    static final String OPEN_ROWS = ". Open rows: ";

    /** Every row that an order can change, with its content. So a row that was changed has a new name. */
    static final String FIND_ROWS = """
            SELECT name FROM (
                SELECT 'order ' || id || ' ' || status || ' ' || filled_quantity AS name, xmin AS writer FROM orders
                UNION ALL
                SELECT 'ledger ' || ref, xmin FROM ledger_txn
                UNION ALL
                SELECT 'command ' || event_id || CASE WHEN published_at IS NULL THEN ' unsent' ELSE ' sent' END, xmin
                FROM outbox
                UNION ALL
                SELECT event_id || ' as number ' || seq || ' of partition ' || partition_id, xmin FROM processed_event
                UNION ALL
                SELECT 'trade ' || partition_id || ':' || seq || ':' || fill_no, xmin FROM trade
                UNION ALL
                SELECT 'partition ' || partition_id || ' at ' || last_seq || ' in epoch ' || epoch, xmin
                FROM engine_partition) rows
            """;

    public enum Point { K1, K2, K3, K4, K5, K6, K7 }

    private final Point chosen;
    private final AtomicInteger callsLeft;
    private final JdbcTemplate jdbc;

    public CrashAspect(@Value("${drill.crash.point}") Point chosen, @Value("${drill.crash.calls}") int calls,
            JdbcTemplate jdbc) {
        this.chosen = chosen;
        this.callsLeft = new AtomicInteger(calls);
        this.jdbc = jdbc;
    }

    /** The line that the aspect writes to the log before the crash starts with this. */
    static String sign(Point point) {
        return "Crash at " + point + ": ";
    }

    /** What the open transaction of this thread has written. Without one, or when it wrote nothing, this is empty. */
    static List<String> findOpenRows(JdbcTemplate jdbc) {
        return jdbc.queryForList(FIND_ROWS + "WHERE writer = pg_current_xact_id()::xid", String.class);
    }

    /** K2. It counts only new orders, because TX-1 stores nothing for a repeat. */
    @Around("execution(* dev.miniexchange.application.port.in.PlaceOrderUseCase.execute(..))")
    public Object afterPlaceOrder(ProceedingJoinPoint call) throws Throwable {
        PlaceOrderResult result = (PlaceOrderResult) call.proceed();
        if (result.created()) {
            reach(chosen, "client order id " + result.order().clientOrderId()
                    + " of account " + result.order().terms().accountId());
        }
        return result;
    }

    private void reach(Point point, String call) {
        if (point == chosen && callsLeft.decrementAndGet() == 0) {
            log.error("{}{}{}{}", sign(point), call, OPEN_ROWS, findOpenRows(jdbc));
            Runtime.getRuntime().halt(EXIT_CODE);
        }
    }
}
