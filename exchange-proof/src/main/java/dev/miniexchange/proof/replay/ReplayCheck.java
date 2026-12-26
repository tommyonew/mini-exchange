package dev.miniexchange.proof.replay;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.domain.matching.EngineResult;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.Trade;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** R1 of section 6.2: gives the processed commands to a new engine and compares its results with the database. */
public final class ReplayCheck {

    private static final String FIND_COMMANDS = """
            SELECT p.partition_id, p.seq, x.payload
            FROM processed_event p JOIN outbox x ON x.event_id = p.event_id
            ORDER BY p.partition_id, p.seq;
            """;
    private static final String FIND_TRADES = """
            SELECT partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity
            FROM trade ORDER BY partition_id, seq, fill_no;
            """;
    private static final String FIND_ORDERS = """
            SELECT id, status, filled_quantity, engine_seq FROM orders ORDER BY id;
            """;

    /** What the replay gives and what the database has. One of them is "nothing" when only the other side knows it. */
    public record Difference(String subject, String replayed, String stored) {
    }

    private record ProcessedCommand(int partitionId, long seq, OrderCommand command) {
    }

    private final OrderCommandCodec codec = new OrderCommandCodec();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate oneMoment;

    public ReplayCheck(DataSource source) {
        jdbc = new JdbcTemplate(source);
        oneMoment = new TransactionTemplate(new DataSourceTransactionManager(source));
        oneMoment.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        oneMoment.setReadOnly(true);
    }

    /** Correct data gives an empty list, at any moment. */
    public List<Difference> replay() {
        Map<String, Object> stored = new LinkedHashMap<>();
        Map<String, Object> replayed = new LinkedHashMap<>();
        oneMoment.executeWithoutResult(open -> {
            jdbc.query(FIND_TRADES, (row, number) -> toTrade(row)).forEach(trade -> stored.put(nameOf(trade), trade));
            jdbc.query(FIND_ORDERS, (row, number) -> toState(row)).forEach(order -> {
                stored.put(nameOf(order), order);
                replayed.put(nameOf(order), new OrderChange(order.orderId(), OrderStatus.ACCEPTED, 0, 0));
            });
            replay(jdbc.query(FIND_COMMANDS, (row, number) -> toCommand(row)), replayed);
        });
        return compare(replayed, stored);
    }

    private static void replay(List<ProcessedCommand> commands, Map<String, Object> replayed) {
        Map<Integer, MatchingEngine> engines = new HashMap<>();
        for (ProcessedCommand processed : commands) {
            MatchingEngine engine = engines.computeIfAbsent(processed.partitionId(),
                    partitionId -> MatchingEngine.restore(partitionId, List.of()));
            EngineResult result = engine.apply(List.of(processed.command()), processed.seq());
            result.trades().forEach(trade -> replayed.put(nameOf(trade), trade));
            result.orderChanges().forEach(order -> replayed.put(nameOf(order), order));
        }
    }

    private static List<Difference> compare(Map<String, Object> replayed, Map<String, Object> stored) {
        Set<String> subjects = new LinkedHashSet<>(replayed.keySet());
        subjects.addAll(stored.keySet());
        return subjects.stream()
                .map(subject -> new Difference(subject, describe(replayed, subject), describe(stored, subject)))
                .filter(difference -> !difference.replayed().equals(difference.stored())).toList();
    }

    private static String describe(Map<String, Object> side, String subject) {
        return Optional.ofNullable(side.get(subject)).map(Object::toString).orElse("nothing");
    }

    private static String nameOf(Trade trade) {
        return "trade " + trade.partitionId() + ":" + trade.seq() + ":" + trade.fillNo();
    }

    private static String nameOf(OrderChange order) {
        return "order " + order.orderId();
    }

    private ProcessedCommand toCommand(ResultSet row) throws SQLException {
        return new ProcessedCommand(row.getInt("partition_id"), row.getLong("seq"),
                codec.read(row.getString("payload")));
    }

    /** An order that still waits has no sequence number. JDBC reads that as 0, a number that the engine never gives. */
    private static OrderChange toState(ResultSet row) throws SQLException {
        return new OrderChange(row.getLong("id"), OrderStatus.valueOf(row.getString("status")),
                row.getLong("filled_quantity"), row.getLong("engine_seq"));
    }

    private static Trade toTrade(ResultSet row) throws SQLException {
        return new Trade(row.getInt("partition_id"), row.getLong("seq"), row.getInt("fill_no"),
                row.getString("symbol"), row.getLong("maker_order_id"), row.getLong("taker_order_id"),
                row.getLong("price"), row.getLong("quantity"));
    }
}
