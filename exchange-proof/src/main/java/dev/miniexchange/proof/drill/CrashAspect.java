package dev.miniexchange.proof.drill;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.PostingKind;
import dev.miniexchange.domain.matching.OrderCommand;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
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
 * <p>Its order puts it outside of the transaction of the method that it wraps (trap T14). So K2 and K6 come after the
 * commit. The ports of the other points have no transaction of their own, and the one of the service is still open
 * there. With this order, Spring supports only Around, and no args in the pointcut: the rest needs an interceptor that
 * comes later.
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

    /** K1. It counts only new orders, because the insert writes nothing for a repeat. */
    @Around("execution(* dev.miniexchange.application.port.out.SaveOrderPort.insertIfAbsent(..))")
    public Object afterInsert(ProceedingJoinPoint call) throws Throwable {
        Optional<?> orderId = (Optional<?>) call.proceed();
        if (orderId.isPresent()) {
            PlaceOrderCommand order = (PlaceOrderCommand) call.getArgs()[0];
            reach(Point.K1, nameOf(order.clientOrderId(), order.terms().accountId()));
        }
        return orderId;
    }

    /** K2. It counts only new orders, because TX-1 stores nothing for a repeat. */
    @Around("execution(* dev.miniexchange.application.port.in.PlaceOrderUseCase.execute(..))")
    public Object afterPlaceOrder(ProceedingJoinPoint call) throws Throwable {
        PlaceOrderResult result = (PlaceOrderResult) call.proceed();
        if (result.created()) {
            reach(Point.K2, nameOf(result.order().clientOrderId(), result.order().terms().accountId()));
        }
        return result;
    }

    /** K3. The relay asks for this only when there is something to send. */
    @Around("execution(* dev.miniexchange.application.port.out.PublishCommandsPort.publish(..))")
    public Object afterPublish(ProceedingJoinPoint call) throws Throwable {
        Object nothing = call.proceed();
        reach(Point.K3, "commands " + list(call, 0, OutboxRow.class).map(OutboxRow::id).toList());
        return nothing;
    }

    /** K4. The holds of new orders go the same way, and so do batches without a trade. They do not count. */
    @Around("execution(* dev.miniexchange.application.port.out.PostLedgerPort.post(..))")
    public Object beforePost(ProceedingJoinPoint call) throws Throwable {
        List<Posting> postings = list(call, 0, Posting.class).toList();
        if (postings.stream().anyMatch(posting -> posting.kind() == PostingKind.TRADE)) {
            reach(Point.K4, "postings " + postings.stream().map(Posting::ref).toList());
        }
        return call.proceed();
    }

    /** K5. A batch asks for this only when it has stored something. */
    @Around("execution(* dev.miniexchange.application.port.out.EnginePartitionPort.advanceSequence(..))")
    public Object afterAdvanceSequence(ProceedingJoinPoint call) throws Throwable {
        Object nothing = call.proceed();
        reach(Point.K5, "partition " + call.getArgs()[0] + " at " + call.getArgs()[1]);
        return nothing;
    }

    /** K6. It counts only batches that stored something, because a batch of duplicates has nothing to repeat. */
    @Around("execution(* dev.miniexchange.application.port.in.RunEngineUseCase.execute(..))")
    public Object afterRunEngine(ProceedingJoinPoint call) throws Throwable {
        BatchOutcome outcome = (BatchOutcome) call.proceed();
        if (outcome.processed() > 0) {
            reach(Point.K6, "partition " + call.getArgs()[0] + " after "
                    + list(call, 1, OrderCommand.class).map(OrderCommand::eventId).toList());
        }
        return outcome;
    }

    /** K7. It counts only partitions that have live orders, because there is no book to build for the others. */
    @Around("execution(* dev.miniexchange.application.port.out.EnginePartitionPort.findLiveOrders(..))")
    public Object afterFindLiveOrders(ProceedingJoinPoint call) throws Throwable {
        List<?> liveOrders = (List<?>) call.proceed();
        if (!liveOrders.isEmpty()) {
            reach(Point.K7, "partition " + call.getArgs()[0] + " with " + liveOrders.size() + " live orders");
        }
        return liveOrders;
    }

    private static <T> Stream<T> list(ProceedingJoinPoint call, int argument, Class<T> type) {
        return ((List<?>) call.getArgs()[argument]).stream().map(type::cast);
    }

    private static String nameOf(String clientOrderId, long accountId) {
        return "client order id " + clientOrderId + " of account " + accountId;
    }

    private void reach(Point point, String call) {
        if (point == chosen && callsLeft.decrementAndGet() == 0) {
            log.error("{}{}{}{}", sign(point), call, OPEN_ROWS, findOpenRows(jdbc));
            Runtime.getRuntime().halt(EXIT_CODE);
        }
    }
}
