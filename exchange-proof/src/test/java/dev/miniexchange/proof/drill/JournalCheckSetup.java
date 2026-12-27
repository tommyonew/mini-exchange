package dev.miniexchange.proof.drill;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.drill.JournalCheck.Finding;
import dev.miniexchange.proof.drill.JournalCheck.StoredOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** A journal and a list of stored orders that a test fills by hand. */
abstract class JournalCheckSetup {

    static final PlaceOrderRequest ORDER = order(7, "a-1", 100);
    static final PlaceOrderRequest OTHER_QUANTITY = order(7, "a-1", 200);
    static final PlaceOrderRequest SECOND_ORDER = order(7, "a-2", 100);
    static final PlaceOrderRequest OTHER_ACCOUNT = order(8, "a-1", 100);

    static final Reply NO_REPLY = new Unknown("no reply");
    static final Reply SERVER_ERROR = new Unknown("Status 500");
    static final Reply NOT_ENOUGH_MONEY = new Refused(422, "INSUFFICIENT_FUNDS");
    static final Reply BACKLOG_FULL = new Refused(503, "BACKLOG_FULL");
    static final Reply ID_REUSED = new Refused(409, "CLIENT_ORDER_ID_REUSED");
    static final Reply ALREADY_FILLED = new Refused(409, "ORDER_ALREADY_FILLED");

    final ClientJournal journal = new ClientJournal();
    final List<StoredOrder> database = new ArrayList<>();

    /** The ids of the checks that found something in a drained system. */
    final List<String> reported() {
        return names(new JournalCheck(journal, () -> new Database(0, database)).checkAfterDraining());
    }

    final List<String> reportedBeforeDraining() {
        return names(new JournalCheck(journal, () -> new Database(3, database)).checkBeforeDraining());
    }

    /** One request for each reply. */
    final void sent(PlaceOrderRequest order, Reply... replies) {
        for (Reply reply : replies) {
            write(new Place(order), reply);
        }
    }

    final void sentCancel(PlaceOrderRequest order, long orderId, Reply reply) {
        write(new Cancel(order, orderId), reply);
    }

    /** The engine has processed no cancel command for this order. */
    final void isInDatabase(long orderId, PlaceOrderRequest order, OrderStatus status) {
        database.add(new StoredOrder(orderId, order, status, false));
    }

    final void isInDatabaseAfterACancelCommand(long orderId, PlaceOrderRequest order, OrderStatus status) {
        database.add(new StoredOrder(orderId, order, status, true));
    }

    static Reply stored(long orderId, PlaceOrderRequest order) {
        return stored(orderId, order, "ACCEPTED");
    }

    static Reply stored(long orderId, PlaceOrderRequest order, String status) {
        return new Stored(new OrderResponse(orderId, order.accountId(), order.clientOrderId(), order.symbol(),
                order.side(), order.limitPrice(), order.quantity(), 0, status,
                Instant.parse("2026-12-25T03:00:00.123456Z"), null));
    }

    private void write(Request request, Reply reply) {
        journal.write(journal.write(request), reply);
    }

    private static List<String> names(List<Finding> findings) {
        return findings.stream().map(Finding::check).toList();
    }

    private static PlaceOrderRequest order(long accountId, String clientOrderId, long quantity) {
        return new PlaceOrderRequest(accountId, clientOrderId, "ALFA", OrderSide.BUY, 9100L, quantity);
    }
}
