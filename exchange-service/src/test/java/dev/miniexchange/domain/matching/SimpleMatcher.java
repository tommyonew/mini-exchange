package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The rule table of section 3.2, written a second time and as simply as possible. It shares no code with the engine.
 * One plain list keeps every order that was ever placed, and every question goes through the whole list. The commands
 * are taken one by one. A batch only decides which results are shown together.
 */
final class SimpleMatcher {

    /** What can happen to a command. The test counts them, so that it notices when one of them never happens. */
    enum Happening {
        TRADE, SELF_TRADE, SELF_TRADE_AFTER_A_TRADE, CANCEL_OF_LIVE_ORDER, CANCEL_OF_FINAL_ORDER,
        CANCEL_WITHOUT_PLACE, PLACE_AFTER_ITS_CANCEL, EARLY_CANCEL_ACCEPTED_LATER, SECOND_COPY
    }

    private final int partitionId;
    private final List<Order> orders = new ArrayList<>();
    private final Set<String> processed = new HashSet<>();
    private final Set<Long> cancelledTooEarly = new HashSet<>();
    private final Map<String, Long> owned = new HashMap<>();
    private final Map<Happening, Integer> happenings = new EnumMap<>(Happening.class);
    private long lastSeq;

    private final List<OrderCommand> accepted = new ArrayList<>();
    private final List<Trade> trades = new ArrayList<>();
    private final List<String> postingRefs = new ArrayList<>();
    private final Set<Order> touched = new LinkedHashSet<>();
    private int duplicates;
    private int tooEarly;

    SimpleMatcher(int partitionId) {
        this.partitionId = partitionId;
    }

    void deposit(Deposit deposit) {
        own(deposit.accountId(), deposit.asset(), deposit.amount());
    }

    void apply(List<OrderCommand> batch) {
        accepted.clear();
        trades.clear();
        postingRefs.clear();
        touched.clear();
        duplicates = 0;
        tooEarly = 0;
        batch.forEach(this::apply);
    }

    private void apply(OrderCommand command) {
        if (processed.contains(command.eventId())) {
            duplicates++;
            happened(Happening.SECOND_COPY);
        } else if (command instanceof OrderCommand.Cancel && find(command.orderId()).isEmpty()) {
            tooEarly++;
            cancelledTooEarly.add(command.orderId());
            happened(Happening.CANCEL_WITHOUT_PLACE);
        } else {
            processed.add(command.eventId());
            accepted.add(command);
            lastSeq++;
            if (command instanceof OrderCommand.Place place) {
                place(place);
            } else {
                cancel(find(command.orderId()).orElseThrow());
            }
        }
    }

    private void place(OrderCommand.Place place) {
        if (cancelledTooEarly.contains(place.orderId())) {
            happened(Happening.PLACE_AFTER_ITS_CANCEL);
        }
        Order taker = new Order(place.orderId(), place.terms(), lastSeq);
        orders.add(taker);
        touched.add(taker);
        int fillNo = 0;
        Optional<Order> maker = bestMaker(taker);
        while (taker.open() > 0 && maker.isPresent()) {
            if (maker.get().terms.accountId() == taker.terms.accountId()) {
                happened(fillNo == 0 ? Happening.SELF_TRADE : Happening.SELF_TRADE_AFTER_A_TRADE);
                close(taker);
            } else {
                fillNo++;
                trade(maker.get(), taker, fillNo);
                maker = bestMaker(taker);
            }
        }
    }

    private void cancel(Order order) {
        if (cancelledTooEarly.contains(order.id)) {
            happened(Happening.EARLY_CANCEL_ACCEPTED_LATER);
        }
        if (order.open() > 0) {
            happened(Happening.CANCEL_OF_LIVE_ORDER);
            close(order);
        } else {
            happened(Happening.CANCEL_OF_FINAL_ORDER);
        }
    }

    private void close(Order order) {
        order.cancelled = true;
        touched.add(order);
        postingRefs.add("RELEASE:" + order.id);
    }

    private void trade(Order maker, Order taker, int fillNo) {
        happened(Happening.TRADE);
        String symbol = taker.terms.symbol();
        long price = maker.terms.limitPrice();
        long quantity = Math.min(maker.open(), taker.open());
        maker.filled += quantity;
        taker.filled += quantity;
        touched.add(maker);
        trades.add(new Trade(partitionId, lastSeq, fillNo, symbol, maker.id, taker.id, price, quantity));
        postingRefs.add("TRADE:" + partitionId + ":" + lastSeq + ":" + fillNo);

        Order buyer = taker.terms.side() == Side.BUY ? taker : maker;
        Order seller = taker.terms.side() == Side.BUY ? maker : taker;
        own(buyer.terms.accountId(), symbol, quantity);
        own(buyer.terms.accountId(), "IDR", -price * quantity);
        own(seller.terms.accountId(), symbol, -quantity);
        own(seller.terms.accountId(), "IDR", price * quantity);
    }

    private Optional<Order> bestMaker(Order taker) {
        Optional<Order> best = Optional.empty();
        for (Order order : orders) {
            if (order.open() > 0 && matches(order, taker) && (best.isEmpty() || goesFirst(order, best.get()))) {
                best = Optional.of(order);
            }
        }
        return best;
    }

    private static boolean matches(Order maker, Order taker) {
        if (!maker.terms.symbol().equals(taker.terms.symbol()) || maker.terms.side() == taker.terms.side()) {
            return false;
        }
        return taker.terms.side() == Side.BUY
                ? taker.terms.limitPrice() >= maker.terms.limitPrice()
                : maker.terms.limitPrice() >= taker.terms.limitPrice();
    }

    /** Both orders are on the same side. */
    private static boolean goesFirst(Order one, Order other) {
        long price = one.terms.limitPrice();
        long otherPrice = other.terms.limitPrice();
        if (price == otherPrice) {
            return one.seq < other.seq;
        }
        return one.terms.side() == Side.BUY ? price > otherPrice : price < otherPrice;
    }

    private Optional<Order> find(long orderId) {
        return orders.stream().filter(order -> order.id == orderId).findFirst();
    }

    private void own(long accountId, String asset, long amount) {
        owned.merge(accountId + " " + asset, amount, Long::sum);
    }

    private void happened(Happening happening) {
        happenings.merge(happening, 1, Integer::sum);
    }

    FilteredBatch filteredBatch() {
        return new FilteredBatch(accepted, duplicates, tooEarly);
    }

    List<Trade> trades() {
        return trades;
    }

    List<String> postingRefs() {
        return postingRefs;
    }

    List<OrderChange> orderChanges() {
        return touched.stream().map(Order::toChange).toList();
    }

    /** What the live orders of this account still need. */
    long held(long accountId, String asset) {
        long held = 0;
        for (Order order : orders) {
            if (order.terms.accountId() == accountId && order.terms.side() == Side.BUY && asset.equals("IDR")) {
                held += order.terms.limitPrice() * order.open();
            }
            if (order.terms.accountId() == accountId && order.terms.side() == Side.SELL
                    && asset.equals(order.terms.symbol())) {
                held += order.open();
            }
        }
        return held;
    }

    /** Everything the account got and did not give away. A hold does not change it. */
    long owned(long accountId, String asset) {
        return owned.getOrDefault(accountId + " " + asset, 0L);
    }

    Map<Happening, Integer> happenings() {
        return happenings;
    }

    List<Long> ordersCancelledButNeverPlaced() {
        return cancelledTooEarly.stream().filter(orderId -> find(orderId).isEmpty()).toList();
    }

    private static final class Order {
        private final long id;
        private final OrderTerms terms;
        private final long seq;
        private long filled;
        private boolean cancelled;

        private Order(long id, OrderTerms terms, long seq) {
            this.id = id;
            this.terms = terms;
            this.seq = seq;
        }

        private long open() {
            return cancelled ? 0 : terms.quantity() - filled;
        }

        private OrderChange toChange() {
            OrderStatus status = filled > 0 ? OrderStatus.PARTIALLY_FILLED : OrderStatus.OPEN;
            if (filled == terms.quantity()) {
                status = OrderStatus.FILLED;
            }
            if (cancelled) {
                status = OrderStatus.CANCELLED;
            }
            return new OrderChange(id, status, filled, seq);
        }
    }
}
