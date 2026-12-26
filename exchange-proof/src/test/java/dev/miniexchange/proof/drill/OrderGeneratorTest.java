package dev.miniexchange.proof.drill;

import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.domain.matching.EngineResult;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderChange;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.proof.drill.OrderGenerator.Step;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** The traffic must be able to break the exchange. So it needs every symbol, trades, cancels, repeats and shortages. */
class OrderGeneratorTest {

    private static final long SEED = 20261226;
    private static final Set<String> SYMBOLS =
            Set.of("ALFA", "BETA", "GAMA", "DELT", "EPSI", "ZETA", "IOTA", "KAPA");

    /** 2,000 steps of one client. */
    private final List<Step> steps = steps(SEED, 0);

    @Test
    void should_give_the_same_steps_when_seed_and_client_are_the_same() {
        assertThat(steps(SEED, 0)).isEqualTo(steps);
        assertThat(newOrders(steps)).hasSizeGreaterThan(1_500);
    }

    @Test
    void should_give_other_orders_when_the_client_or_the_seed_is_another_one() {
        List<Object> values = values(steps);

        assertThat(values(steps(SEED, 1))).isNotEqualTo(values);
        assertThat(values(steps(SEED + 1, 0))).isNotEqualTo(values);
    }

    /** The seeds are chosen so that a missing separator gives the same id twice, for example 1 and 11 with 1. */
    @Test
    void should_never_give_the_same_id_to_two_clients_or_two_seeds() {
        List<String> ids = new ArrayList<>();
        for (long seed : new long[] {Long.MIN_VALUE, -11, -1, 0, 1, 11, 111, Long.MAX_VALUE}) {
            for (int client = 0; client < 12; client++) {
                newOrders(steps(seed, client)).forEach(order -> ids.add(order.clientOrderId()));
            }
        }

        assertThat(ids).hasSizeGreaterThan(100_000).doesNotHaveDuplicates()
                .allSatisfy(id -> assertThat(id).matches("[A-Za-z0-9_-]{1,64}"));
    }

    @Test
    void should_give_orders_with_near_prices_and_small_quantities() {
        assertThat(newOrders(steps)).allSatisfy(order -> {
            assertThat(order.accountId()).isBetween(1L, 20L);
            assertThat(order.symbol()).isIn(SYMBOLS);
            assertThat(order.limitPrice()).isBetween(9_950L, 10_050L);
            assertThat(order.quantity()).isBetween(1L, 100L);
        });
    }

    /** About 1,600 new orders: 200 for each symbol, 800 for each side, 80 for each account. */
    @Test
    void should_use_every_symbol_every_side_and_every_account() {
        assertThat(count(PlaceOrderRequest::symbol)).hasSize(8).allSatisfy((symbol, orders) ->
                assertThat(orders).isBetween(140L, 260L));
        assertThat(count(PlaceOrderRequest::side)).hasSize(2).allSatisfy((side, orders) ->
                assertThat(orders).isBetween(700L, 900L));
        assertThat(count(PlaceOrderRequest::accountId)).hasSize(20).allSatisfy((account, orders) ->
                assertThat(orders).isBetween(40L, 120L));
    }

    @Test
    void should_cancel_and_repeat_only_orders_that_it_gave_before() {
        Set<PlaceOrderRequest> given = new HashSet<>();
        int cancels = 0;
        int repeats = 0;
        for (Step step : steps) {
            if (step.cancel()) {
                assertThat(given).contains(step.order());
                cancels++;
            } else if (!given.add(step.order())) {
                repeats++;
            }
        }

        assertThat(cancels).isBetween(150, 250);
        assertThat(repeats).isBetween(150, 250);
    }

    /** An older order is mostly filled or cancelled already. Then its cancel would test nothing. */
    @Test
    void should_cancel_and_repeat_only_the_last_twenty_orders() {
        List<PlaceOrderRequest> given = new ArrayList<>();
        for (Step step : steps) {
            if (given.contains(step.order())) {
                assertThat(given.subList(Math.max(0, given.size() - 20), given.size())).contains(step.order());
            } else {
                given.add(step.order());
            }
        }

        assertThat(given).hasSizeGreaterThan(1_500);
        assertThat(steps).anyMatch(step -> step.cancel()
                && steps.indexOf(step) - steps.indexOf(new Step(step.order(), false)) > 10);
    }

    /** Eight clients, and an engine that takes one step of each in turn, without the check for money. */
    @Test
    void should_trade_most_orders_and_leave_some_partly_filled() {
        List<OrderCommand> commands = new ArrayList<>();
        for (int client = 0; client < 8; client++) {
            newOrders(steps(SEED, client)).stream().limit(250).forEach(order -> commands.add(place(commands, order)));
        }

        EngineResult result = MatchingEngine.restore(0, List.of()).apply(commands, 1);

        Set<Long> traded = result.trades().stream()
                .flatMap(trade -> Stream.of(trade.makerOrderId(), trade.takerOrderId())).collect(toSet());
        assertThat(commands).hasSize(2_000);
        assertThat(traded).hasSizeGreaterThan(1_000);
        assertThat(result.orderChanges().stream().map(OrderChange::status))
                .contains(OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED, OrderStatus.CANCELLED);
    }

    /** One deposit of cash and eight of shares for each account. */
    @Test
    void should_give_every_account_cash_and_shares_of_every_symbol() {
        List<DepositRequest> deposits = OrderGenerator.deposits();

        assertThat(deposits).hasSize(180);
        assertThat(deposits.stream().map(DepositRequest::depositId)).doesNotHaveDuplicates()
                .allSatisfy(id -> assertThat(id).matches("[A-Za-z0-9_-]{1,64}"));
        assertThat(deposits.stream().map(DepositRequest::accountId).collect(toSet())).hasSize(20)
                .allSatisfy(account -> assertThat(account).isBetween(1L, 20L));
        assertThat(deposits.stream().map(DepositRequest::asset).collect(toSet())).hasSize(9)
                .contains("IDR").containsAll(SYMBOLS);
        assertThat(deposits).allSatisfy(deposit -> assertThat(deposit.amount()).isPositive());
    }

    /** The first buy orders of one client alone already need more cash than the poorest account has. */
    @Test
    void should_ask_the_poorest_account_for_more_than_it_has() {
        long cash = OrderGenerator.deposits().stream()
                .filter(deposit -> deposit.accountId() == 1 && deposit.asset().equals("IDR"))
                .mapToLong(DepositRequest::amount).sum();
        long wanted = newOrders(steps).stream().limit(400)
                .filter(order -> order.accountId() == 1 && order.side() == OrderSide.BUY)
                .mapToLong(order -> order.limitPrice() * order.quantity()).sum();

        assertThat(cash).isPositive();
        assertThat(wanted).isGreaterThan(cash);
    }

    private static List<Step> steps(long seed, int client) {
        OrderGenerator generator = new OrderGenerator(seed, client);
        return Stream.generate(generator::next).limit(2_000).toList();
    }

    private static List<PlaceOrderRequest> newOrders(List<Step> steps) {
        return steps.stream().map(Step::order).distinct().toList();
    }

    /** Everything but the ids, which differ in any case. */
    private static List<Object> values(List<Step> steps) {
        return newOrders(steps).stream().map(order -> (Object) List.of(order.accountId(), order.symbol(),
                order.side(), order.limitPrice(), order.quantity())).toList();
    }

    private <T> Map<T, Long> count(Function<PlaceOrderRequest, T> field) {
        return newOrders(steps).stream().collect(groupingBy(field, counting()));
    }

    private static OrderCommand place(List<OrderCommand> earlier, PlaceOrderRequest order) {
        long orderId = earlier.size() + 1;
        return new OrderCommand.Place("PLACE:" + orderId, orderId, new OrderTerms(order.accountId(), order.symbol(),
                Side.valueOf(order.side().name()), order.limitPrice(), order.quantity()));
    }
}
