package dev.miniexchange.proof.replay;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.domain.matching.CommandFilter;
import dev.miniexchange.domain.matching.EngineResult;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * R1 of section 6.2: gives the processed commands to a new engine and compares its trades and orders with the database.
 * It also compares each command with its order, because a replay of wrong commands proves nothing. It does not look for
 * gaps in the sequence numbers, because I9 of the audit does that.
 */
public final class ReplayCheck {

    private static final String PLACE_EVENT = "PLACE:";
    private static final String CANCEL_EVENT = "CANCEL:";

    /** The outer join keeps a processed id that has no outbox row. An inner join would drop it in silence. */
    private static final String FIND_COMMANDS = """
            SELECT p.event_id, p.partition_id, p.seq,
                   x.partition_id AS sent_to, x.message_key, x.order_id, x.created_at, x.payload
            FROM processed_event p LEFT JOIN outbox x ON x.event_id = p.event_id
            ORDER BY p.partition_id, p.seq;
            """;
    private static final String FIND_TRADES = """
            SELECT partition_id, seq, fill_no, symbol, maker_order_id, taker_order_id, price, quantity
            FROM trade ORDER BY partition_id, seq, fill_no;
            """;
    private static final String FIND_ORDERS = """
            SELECT o.id, o.account_id, o.symbol, o.side, o.limit_price, o.quantity,
                   o.status, o.filled_quantity, o.engine_seq, i.partition_id
            FROM orders o JOIN instrument i ON i.symbol = o.symbol ORDER BY o.id;
            """;

    /**
     * What the replay gives and what the database has for one trade, order or command. For a command, the first one is
     * what its order calls for. One of the two is "nothing" when only the other side knows the subject.
     */
    public record Difference(String subject, String replayed, String stored) {
    }

    private record OutboxRow(int partitionId, String key, long orderId, Instant createdAt, String payload) {
    }

    /** The partition whose engine processed a command, and what the relay sent. */
    private record Processed(int partitionId, Optional<OutboxRow> outboxRow) {
    }

    private record StoredCommand(String eventId, long seq, Processed processed) {
    }

    private record StoredOrder(OrderTerms terms, int partitionId, OrderChange state) {
    }

    private record Database(List<Trade> trades, List<StoredCommand> commands, List<StoredOrder> orders) {
    }

    private final OrderCommandCodec codec = new OrderCommandCodec();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate oneMoment;

    /** Needs no Spring context. Call it without an open transaction, or the isolation level of the caller counts. */
    public ReplayCheck(DataSource source) {
        jdbc = new JdbcTemplate(source);
        oneMoment = new TransactionTemplate(new DataSourceTransactionManager(source));
        oneMoment.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        oneMoment.setReadOnly(true);
    }

    /** Correct data gives an empty list at any moment, also while orders flow. */
    public List<Difference> replay() {
        Database now = oneMoment.execute(open -> new Database(
                jdbc.query(FIND_TRADES, (row, number) -> toTrade(row)),
                jdbc.query(FIND_COMMANDS, (row, number) -> toCommand(row)),
                jdbc.query(FIND_ORDERS, (row, number) -> toOrder(row))));
        Map<String, Object> stored = new LinkedHashMap<>();
        now.commands().forEach(command -> stored.put(nameOf(command), command.processed()));
        now.trades().forEach(trade -> stored.put(nameOf(trade), trade));
        now.orders().forEach(order -> stored.put(nameOf(order.state()), order.state()));
        return compare(replay(now), stored);
    }

    private Map<String, Object> replay(Database now) {
        Map<String, StoredOrder> ordersByEventId = new HashMap<>();
        now.orders().forEach(order -> {
            ordersByEventId.put(PLACE_EVENT + order.state().orderId(), order);
            ordersByEventId.put(CANCEL_EVENT + order.state().orderId(), order);
        });
        Map<String, Object> replayed = new LinkedHashMap<>();
        now.commands().stream()
                .collect(Collectors.groupingBy(command -> command.processed().partitionId(), TreeMap::new,
                        Collectors.toList()))
                .forEach((partitionId, commands) ->
                        replayed.putAll(replay(partitionId, commands, ordersByEventId)));
        now.orders().stream().map(StoredOrder::state).forEach(order -> replayed.putIfAbsent(nameOf(order),
                new OrderChange(order.orderId(), OrderStatus.ACCEPTED, 0, 0)));
        return replayed;
    }

    /** The same steps as in the service: first the filter, then the engine. Each command keeps its stored number. */
    private Map<String, Object> replay(int partitionId, List<StoredCommand> commands,
                                       Map<String, StoredOrder> ordersByEventId) {
        Map<String, Object> replayed = new LinkedHashMap<>();
        MatchingEngine engine = MatchingEngine.restore(partitionId, List.of());
        Set<String> processedIds = new HashSet<>();
        for (StoredCommand stored : commands) {
            Optional.ofNullable(ordersByEventId.get(stored.eventId())).flatMap(order -> calledForBy(order, stored))
                    .ifPresent(needed -> replayed.put(nameOf(stored), needed));
            List<OrderCommand> sent = read(stored);
            List<OrderCommand> accepted = CommandFilter.select(sent, findKnown(sent, processedIds)).accepted();
            if (accepted.size() < sent.size()) {
                replayed.put(nameOf(stored), "skipped by rule M8 or M9");
            }
            EngineResult result = engine.apply(accepted, stored.seq());
            result.trades().forEach(trade -> replayed.put(nameOf(trade), trade));
            result.orderChanges().forEach(order -> replayed.put(nameOf(order), order));
            accepted.forEach(command -> processedIds.add(command.eventId()));
        }
        return replayed;
    }

    /** Only the ids that the filter asks for, as in the service. It copies the set, so all ids would take too long. */
    private static Set<String> findKnown(List<OrderCommand> commands, Set<String> processedIds) {
        return commands.stream()
                .flatMap(command -> Stream.of(command.eventId(), PLACE_EVENT + command.orderId()))
                .filter(processedIds::contains).collect(Collectors.toSet());
    }

    /** The service writes a row and its payload with the same time, so the time of the row belongs in the payload. */
    private Optional<Processed> calledForBy(StoredOrder order, StoredCommand stored) {
        long orderId = order.state().orderId();
        String symbol = order.terms().symbol();
        OrderCommand command = stored.eventId().startsWith(PLACE_EVENT)
                ? new OrderCommand.Place(stored.eventId(), orderId, order.terms())
                : new OrderCommand.Cancel(stored.eventId(), orderId);
        return stored.processed().outboxRow().map(OutboxRow::createdAt)
                .map(at -> new OutboxRow(order.partitionId(), symbol, orderId, at, codec.write(command, symbol, at)))
                .map(row -> new Processed(order.partitionId(), Optional.of(row)));
    }

    /** What the engine got. It is nothing without an outbox row, or when the payload is not a command. */
    private List<OrderCommand> read(StoredCommand stored) {
        try {
            return stored.processed().outboxRow().map(row -> codec.read(row.payload())).stream().toList();
        } catch (IllegalArgumentException e) {
            // This is not silent: no order calls for such a payload, so the command is already a difference.
            return List.of();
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

    private static String nameOf(StoredCommand command) {
        return "command " + command.eventId();
    }

    private static String nameOf(Trade trade) {
        return "trade " + trade.partitionId() + ":" + trade.seq() + ":" + trade.fillNo();
    }

    private static String nameOf(OrderChange order) {
        return "order " + order.orderId();
    }

    private static StoredCommand toCommand(ResultSet row) throws SQLException {
        Optional<OutboxRow> sent = row.getString("payload") == null ? Optional.empty()
                : Optional.of(new OutboxRow(row.getInt("sent_to"), row.getString("message_key"),
                        row.getLong("order_id"), row.getTimestamp("created_at").toInstant(), row.getString("payload")));
        return new StoredCommand(row.getString("event_id"), row.getLong("seq"),
                new Processed(row.getInt("partition_id"), sent));
    }

    private static Trade toTrade(ResultSet row) throws SQLException {
        return new Trade(row.getInt("partition_id"), row.getLong("seq"), row.getInt("fill_no"),
                row.getString("symbol"), row.getLong("maker_order_id"), row.getLong("taker_order_id"),
                row.getLong("price"), row.getLong("quantity"));
    }

    /** An order that still waits has no sequence number. JDBC reads that as 0, a number that the engine never gives. */
    private static StoredOrder toOrder(ResultSet row) throws SQLException {
        OrderTerms terms = new OrderTerms(row.getLong("account_id"), row.getString("symbol"),
                Side.valueOf(row.getString("side")), row.getLong("limit_price"), row.getLong("quantity"));
        return new StoredOrder(terms, row.getInt("partition_id"), new OrderChange(row.getLong("id"),
                OrderStatus.valueOf(row.getString("status")), row.getLong("filled_quantity"),
                row.getLong("engine_seq")));
    }
}
