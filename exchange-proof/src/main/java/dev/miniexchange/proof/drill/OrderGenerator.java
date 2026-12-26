package dev.miniexchange.proof.drill;

import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/** The random orders of one client. The same seed and client give the same steps, whatever the service answers. */
public final class OrderGenerator {

    private static final List<String> SYMBOLS =
            List.of("ALFA", "BETA", "GAMA", "DELT", "EPSI", "ZETA", "IOTA", "KAPA");
    private static final int ACCOUNTS = 20;

    /** Eleven prices for buyers and sellers alike. So about half of all pairs of orders match. */
    private static final int LOWEST_PRICE = 9_950;
    private static final int PRICES = 11;
    private static final int PRICE_STEP = 10;
    private static final int HIGHEST_QUANTITY = 100;

    /** Account 1 can pay for about two orders, and account 20 for forty. So the poor ones soon get a 422. */
    private static final long CASH = 1_000_000;
    private static final long SHARES = 100;

    /** Of 100 steps, 10 are a cancel and 10 are a repeat of one of the last orders. */
    private static final int ALL_STEPS = 100;
    private static final int CANCELS = 10;
    private static final int CANCELS_AND_REPEATS = 20;
    private static final int LAST_ORDERS = 20;

    /** Place this order, or cancel it. The order of a cancel or of a repeat was given in an earlier step. */
    public record Step(PlaceOrderRequest order, boolean cancel) {
    }

    private final String idPrefix;
    private final Random random;
    private final List<PlaceOrderRequest> lastOrders = new ArrayList<>();
    private int orders;

    public OrderGenerator(long seed, int client) {
        idPrefix = "s" + seed + "-c" + client + "-";
        random = new Random(idPrefix.hashCode());
    }

    /** What the accounts need before the first order. */
    public static List<DepositRequest> deposits() {
        List<DepositRequest> deposits = new ArrayList<>();
        for (long account = 1; account <= ACCOUNTS; account++) {
            deposits.add(new DepositRequest("start-" + account + "-IDR", account, "IDR", account * CASH));
            for (String symbol : SYMBOLS) {
                deposits.add(new DepositRequest("start-" + account + "-" + symbol, account, symbol, account * SHARES));
            }
        }
        return deposits;
    }

    public Step next() {
        int choice = random.nextInt(ALL_STEPS);
        if (lastOrders.isEmpty() || choice >= CANCELS_AND_REPEATS) {
            return new Step(newOrder(), false);
        }
        return new Step(lastOrders.get(random.nextInt(lastOrders.size())), choice < CANCELS);
    }

    private PlaceOrderRequest newOrder() {
        orders++;
        PlaceOrderRequest order = new PlaceOrderRequest(1L + random.nextInt(ACCOUNTS), idPrefix + orders,
                SYMBOLS.get(random.nextInt(SYMBOLS.size())), random.nextBoolean() ? OrderSide.BUY : OrderSide.SELL,
                (long) LOWEST_PRICE + random.nextInt(PRICES) * PRICE_STEP, 1L + random.nextInt(HIGHEST_QUANTITY));
        lastOrders.add(order);
        if (lastOrders.size() > LAST_ORDERS) {
            lastOrders.remove(0);
        }
        return order;
    }
}
