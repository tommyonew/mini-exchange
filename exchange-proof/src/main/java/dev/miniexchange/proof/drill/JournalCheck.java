package dev.miniexchange.proof.drill;

import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Compares what the clients were told with what is stored: the checks C1 to C7. */
@RequiredArgsConstructor
public final class JournalCheck {

    private static final Set<OrderStatus> FINAL = EnumSet.of(OrderStatus.FILLED, OrderStatus.CANCELLED);

    public record Finding(String check, String detail) {
    }

    /** The last value says whether the engine has processed a cancel command for the order. */
    public record StoredOrder(long orderId, PlaceOrderRequest order, OrderStatus status, boolean cancelProcessed) {
    }

    /** One moment of the database. It is drained when no command of a live order waits for the engine. */
    public record Database(long pendingCommands, List<StoredOrder> orders) {

        private static final String FIND_ORDERS = """
                SELECT o.id, o.account_id, o.client_order_id, o.symbol, o.side, o.limit_price, o.quantity, o.status,
                       EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = 'CANCEL:' || o.id) AS cancel_processed
                FROM orders o;
                """;
        private static final String COUNT_PENDING = """
                SELECT count(*) FROM outbox x JOIN orders o ON o.id = x.order_id
                WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
                  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id);
                """;

        /** Both questions see the same moment, also when a request that the client gave up still stores its order. */
        public static Database read(DataSource source) {
            JdbcTemplate jdbc = new JdbcTemplate(source);
            TransactionTemplate oneMoment = new TransactionTemplate(new DataSourceTransactionManager(source));
            oneMoment.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
            oneMoment.setReadOnly(true);
            return oneMoment.execute(open -> {
                List<StoredOrder> orders = jdbc.query(FIND_ORDERS, (row, number) -> toStoredOrder(row));
                return new Database(jdbc.queryForObject(COUNT_PENDING, Long.class), orders);
            });
        }

        private static StoredOrder toStoredOrder(ResultSet row) throws SQLException {
            PlaceOrderRequest order = new PlaceOrderRequest(row.getLong("account_id"),
                    row.getString("client_order_id"), row.getString("symbol"), OrderSide.valueOf(row.getString("side")),
                    row.getLong("limit_price"), row.getLong("quantity"));
            return new StoredOrder(row.getLong("id"), order, OrderStatus.valueOf(row.getString("status")),
                    row.getBoolean("cancel_processed"));
        }
    }

    /** A request that got 200, 201 or 202, and the order in the reply. */
    private record Confirmed(Request request, long orderId, PlaceOrderRequest terms) {
    }

    private final ClientJournal journal;
    private final Supplier<Database> database;

    /** C1, C2, C3, C6 and C7. They hold whenever no request is under way. */
    public List<Finding> checkBeforeDraining() {
        return find(false);
    }

    /** All seven checks. C4 and C5 would report every order that only waits for the engine, so this needs draining. */
    public List<Finding> checkAfterDraining() {
        return find(true);
    }

    /** With traffic, the journal and the database show two different moments, and correct orders look wrong. */
    private List<Finding> find(boolean drained) {
        List<Exchange> sent = journal.exchanges();
        Database now = database.get();
        if (sent.stream().anyMatch(exchange -> exchange.reply().isEmpty()) || !journal.exchanges().equals(sent)) {
            throw new IllegalStateException("Requests are under way. End the traffic before the checks");
        }
        if (drained && now.pendingCommands() > 0) {
            throw new IllegalStateException("The system is not drained, pending commands: " + now.pendingCommands());
        }
        List<Confirmed> confirmed = sent.stream().flatMap(JournalCheck::confirmed).toList();
        Stream<Finding> atAnyTime = Stream.of(findMissing(confirmed, now.orders()),
                findDoubled(confirmed, now.orders()), findUnsent(sent, now.orders()),
                findCancelledUnasked(sent, now.orders())).flatMap(Function.identity());
        Stream<Finding> onlyDrained = drained ? findNotFinished(confirmed, now.orders()) : Stream.empty();
        return Stream.concat(atAnyTime, onlyDrained).distinct().sorted(Comparator.comparing(Finding::check)).toList();
    }

    /** C1. The reply must also show the terms that the client sent. */
    private static Stream<Finding> findMissing(List<Confirmed> confirmed, List<StoredOrder> stored) {
        Map<Long, PlaceOrderRequest> terms = stored.stream()
                .collect(Collectors.toMap(StoredOrder::orderId, StoredOrder::order));
        return confirmed.stream().filter(told -> told.request() instanceof Place place
                        && !(place.order().equals(told.terms()) && place.order().equals(terms.get(told.orderId()))))
                .map(told -> new Finding("C1", "%s was confirmed as order %d with %s, but stored is %s".formatted(
                        told.request(), told.orderId(), told.terms(), terms.get(told.orderId()))));
    }

    /** C2. The stored orders count too. So a second copy is found, even when no client was told about it. */
    private static Stream<Finding> findDoubled(List<Confirmed> confirmed, List<StoredOrder> stored) {
        Map<String, Set<Long>> ids = new TreeMap<>();
        confirmed.forEach(told -> addId(ids, told.request().order(), told.orderId()));
        stored.forEach(order -> addId(ids, order.order(), order.orderId()));
        return ids.entrySet().stream().filter(entry -> entry.getValue().size() > 1)
                .map(entry -> new Finding("C2", entry.getKey() + " has the order ids " + entry.getValue()));
    }

    private static void addId(Map<String, Set<Long>> ids, PlaceOrderRequest order, long orderId) {
        String name = "Client order id " + order.clientOrderId() + " of account " + order.accountId();
        ids.computeIfAbsent(name, key -> new TreeSet<>()).add(orderId);
    }

    /**
     * C3 and C6. An order that is stored with other terms than the client sent is an order that nobody sent. A cancel
     * only follows a confirmed order, so its reply changes nothing here.
     */
    private static Stream<Finding> findUnsent(List<Exchange> sent, List<StoredOrder> stored) {
        Map<PlaceOrderRequest, Boolean> onlyRefused = sent.stream().collect(Collectors.toMap(
                exchange -> exchange.request().order(),
                exchange -> exchange.reply().orElseThrow() instanceof Refused, Boolean::logicalAnd));
        return stored.stream().filter(order -> onlyRefused.getOrDefault(order.order(), true))
                .map(order -> onlyRefused.containsKey(order.order())
                        ? new Finding("C6", order + " is stored, but every reply refused it")
                        : new Finding("C3", order + " is stored, but no client sent it"));
    }

    /**
     * C7. When an account would trade with itself, the engine cancels the order without a command. That is not looked
     * at. A request counts whatever its reply was, because the service may have stored it before the reply went wrong
     * or got lost.
     */
    private static Stream<Finding> findCancelledUnasked(List<Exchange> sent, List<StoredOrder> stored) {
        Set<Long> asked = sent.stream().map(Exchange::request).filter(Cancel.class::isInstance)
                .map(request -> ((Cancel) request).orderId()).collect(Collectors.toSet());
        return stored.stream().filter(order -> order.status() == OrderStatus.CANCELLED && order.cancelProcessed())
                .filter(order -> !asked.contains(order.orderId()))
                .map(order -> new Finding("C7", order + " is cancelled by a command, but no client asked for it"));
    }

    /** C4 and C5. */
    private static Stream<Finding> findNotFinished(List<Confirmed> confirmed, List<StoredOrder> stored) {
        Map<Long, OrderStatus> status = stored.stream()
                .collect(Collectors.toMap(StoredOrder::orderId, StoredOrder::status));
        Stream<Finding> live = confirmed.stream().map(Confirmed::request)
                .filter(request -> request instanceof Cancel cancel && !FINAL.contains(status.get(cancel.orderId())))
                .map(cancel -> new Finding("C4", cancel + " was confirmed, but the order is "
                        + status.get(((Cancel) cancel).orderId())));
        Stream<Finding> waiting = stored.stream().filter(order -> order.status() == OrderStatus.ACCEPTED)
                .map(order -> new Finding("C5", order + " still waits for the engine"));
        return Stream.concat(live, waiting);
    }

    private static Stream<Confirmed> confirmed(Exchange exchange) {
        return exchange.reply().stream().filter(Stored.class::isInstance).map(reply -> ((Stored) reply).order())
                .map(order -> new Confirmed(exchange.request(), order.orderId(), new PlaceOrderRequest(
                        order.accountId(), order.clientOrderId(), order.symbol(), order.side(), order.limitPrice(),
                        order.quantity())));
    }
}
