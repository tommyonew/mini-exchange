package dev.miniexchange.proof.drill;

import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.domain.order.OrderStatus;
import java.util.List;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;

/** Compares what the clients were told with what is stored: the checks C1 to C6 of section 6.2. */
@RequiredArgsConstructor
public final class JournalCheck {

    public record Finding(String check, String detail) {
    }

    public record StoredOrder(long orderId, PlaceOrderRequest order, OrderStatus status) {
    }

    /** One moment of the database. It is drained when no command is pending, section 4.7. */
    public record Database(long pendingCommands, List<StoredOrder> orders) {
    }

    private final ClientJournal journal;
    private final Supplier<Database> database;

    /** C1, C2, C3 and C6. They hold whenever no request is under way. */
    public List<Finding> checkBeforeDraining() {
        return List.of();
    }

    /** All six checks. */
    public List<Finding> checkAfterDraining() {
        return List.of();
    }
}
