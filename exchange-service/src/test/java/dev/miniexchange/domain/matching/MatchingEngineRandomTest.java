package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.cancel;
import static dev.miniexchange.domain.matching.EngineCommands.place;
import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.Postings;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Random commands go through the filter and the engine, and through a simple model of the same rules. */
class MatchingEngineRandomTest {

    private static final int SEEDS = 200;
    private static final int COMMANDS = 500;
    private static final int PARTITION = 3;
    private static final List<Long> ACCOUNTS = List.of(11L, 12L, 13L, 14L);
    private static final List<String> ASSETS = List.of("IDR", "ALFA", "IOTA");
    private static final long UNKNOWN_ORDER = 9_000;
    private static final EngineResult NO_RESULT = new EngineResult(List.of(), List.of(), List.of());

    @Test
    void should_match_like_the_simple_model() {
        forEachSeed(random -> {
            SimpleMatcher model = new SimpleMatcher(PARTITION);
            EngineRun run = new EngineRun();
            for (List<OrderCommand> batch : cut(randomCommands(random), random)) {
                model.apply(batch);
                Settled settled = run.settle(batch);
                EngineResult result = settled.result();
                assertThat(settled.filtered()).as("filter, batch %d", run.batches).isEqualTo(model.filteredBatch());
                assertThat(result.trades()).as("trades, batch %d", run.batches).isEqualTo(model.trades());
                assertThat(result.orderChanges()).as("order changes, batch %d", run.batches)
                        .containsExactlyInAnyOrderElementsOf(model.orderChanges());
                assertThat(result.postings()).as("postings, batch %d", run.batches).extracting(Posting::ref)
                        .containsExactlyInAnyOrderElementsOf(model.postingRefs());
            }
            assertThat(model.happenings()).containsOnlyKeys(SimpleMatcher.Happening.values());
            assertThat(model.ordersCancelledButNeverPlaced()).isNotEmpty();
        });
    }

    @Test
    void should_never_go_below_zero_when_postings_are_applied() {
        forEachSeed(random -> {
            List<OrderCommand> commands = randomCommands(random);
            SimpleMatcher model = new SimpleMatcher(PARTITION);
            SimpleLedger ledger = new SimpleLedger();
            for (Deposit deposit : depositsFor(commands)) {
                model.deposit(deposit);
                ledger.apply(Postings.deposit(deposit));
            }
            EngineRun run = new EngineRun();
            for (List<OrderCommand> batch : cut(commands, random)) {
                model.apply(batch);
                Settled settled = run.settle(batch);
                settled.result().trades().forEach(run::assertPriceIsWithinLimits);
                for (Posting posting : settled.postings()) {
                    ledger.apply(posting);
                    assertThat(ledger.belowZero()).as("%s, batch %d", posting, run.batches).isEmpty();
                }
                assertBalances(ledger, model, run.batches);
            }
        });
    }

    @Test
    void should_keep_the_total_of_every_asset() {
        forEachSeed(random -> {
            List<OrderCommand> commands = randomCommands(random);
            Map<String, Long> deposited = new HashMap<>();
            SimpleLedger ledger = new SimpleLedger();
            for (Deposit deposit : depositsFor(commands)) {
                deposited.merge(deposit.asset(), deposit.amount(), Long::sum);
                ledger.apply(Postings.deposit(deposit));
            }
            for (Posting posting : settleAll(cut(commands, random)).postings) {
                ledger.apply(posting);
                assertThat(ledger.totals()).as("after %s", posting).isEqualTo(deposited);
            }
        });
    }

    /** Stops at the first seed that fails, and puts the seed in front of the message. */
    private static void forEachSeed(Consumer<Random> round) {
        for (long seed = 1; seed <= SEEDS; seed++) {
            try {
                round.accept(new Random(seed));
            } catch (RuntimeException | AssertionError failure) {
                throw new AssertionError("seed " + seed + ": " + failure.getMessage(), failure);
            }
        }
    }

    /**
     * Few accounts, symbols and prices, so that orders often meet. A cancel is mostly for a young order, sometimes for
     * one that is placed a little later, and rarely for one that never comes. A second copy repeats one of the last 30
     * commands. The order ids do not follow the order of arrival. One seed gives the same commands in every test.
     */
    private static List<OrderCommand> randomCommands(Random random) {
        List<Long> orderIds = LongStream.rangeClosed(1, COMMANDS + 5).boxed().collect(Collectors.toList());
        Collections.shuffle(orderIds, random);
        List<OrderCommand> commands = new ArrayList<>();
        int placed = 0;
        while (commands.size() < COMMANDS) {
            int dice = random.nextInt(100);
            if (dice < 60 || commands.isEmpty()) {
                commands.add(place(orderIds.get(placed), randomTerms(random)));
                placed++;
            } else if (dice < 83) {
                commands.add(cancel(orderIds.get(Math.max(0, placed + 4 - random.nextInt(30)))));
            } else if (dice < 85) {
                commands.add(cancel(UNKNOWN_ORDER + random.nextInt(100)));
            } else {
                commands.add(commands.get(commands.size() - 1 - random.nextInt(Math.min(30, commands.size()))));
            }
        }
        return commands;
    }

    private static OrderTerms randomTerms(Random random) {
        long accountId = ACCOUNTS.get(random.nextInt(ACCOUNTS.size()));
        String symbol = random.nextBoolean() ? "ALFA" : "IOTA";
        Side side = random.nextBoolean() ? Side.BUY : Side.SELL;
        return new OrderTerms(accountId, symbol, side, 98 + random.nextInt(5), 1 + random.nextInt(10));
    }

    private static List<List<OrderCommand>> cut(List<OrderCommand> commands, Random random) {
        List<List<OrderCommand>> batches = new ArrayList<>();
        int start = 0;
        while (start < commands.size()) {
            int end = Math.min(commands.size(), start + 1 + random.nextInt(20));
            batches.add(commands.subList(start, end));
            start = end;
        }
        return batches;
    }

    /** One deposit for each order: exactly what its hold takes, and not one rupiah or share more. */
    private static List<Deposit> depositsFor(List<OrderCommand> commands) {
        List<Deposit> deposits = new ArrayList<>();
        for (OrderCommand command : commands.stream().distinct().toList()) {
            if (command instanceof OrderCommand.Place place) {
                OrderTerms terms = place.terms();
                String id = "for-order-" + place.orderId();
                deposits.add(terms.side() == Side.BUY
                        ? new Deposit(id, terms.accountId(), "IDR", terms.limitPrice() * terms.quantity())
                        : new Deposit(id, terms.accountId(), terms.symbol(), terms.quantity()));
            }
        }
        return deposits;
    }

    private static EngineRun settleAll(List<List<OrderCommand>> batches) {
        EngineRun run = new EngineRun();
        batches.forEach(run::settle);
        return run;
    }

    private static void assertBalances(SimpleLedger ledger, SimpleMatcher model, int batch) {
        for (long accountId : ACCOUNTS) {
            for (String asset : ASSETS) {
                long held = ledger.balance(accountId, asset, Bucket.HELD);
                long available = ledger.balance(accountId, asset, Bucket.AVAILABLE);
                assertThat(held).as("%s held by %d, batch %d", asset, accountId, batch)
                        .isEqualTo(model.held(accountId, asset));
                assertThat(available + held).as("%s owned by %d, batch %d", asset, accountId, batch)
                        .isEqualTo(model.owned(accountId, asset));
            }
        }
    }

    /** One settled batch. The postings are the holds of its new orders and then the postings of the engine. */
    private record Settled(FilteredBatch filtered, EngineResult result, List<Posting> postings) {
    }

    /** Does TX-1 and TX-2 for one partition. Maps take the place of the tables. */
    private static final class EngineRun {
        private final Map<Long, OrderTerms> terms = new HashMap<>();
        private final Map<String, Long> processed = new HashMap<>();
        private final List<Posting> postings = new ArrayList<>();
        private final MatchingEngine engine = MatchingEngine.restore(PARTITION, List.of());
        private int batches;

        private Settled settle(List<OrderCommand> batch) {
            batches++;
            List<Posting> added = holdNewOrders(batch);
            Set<String> known = batch.stream()
                    .flatMap(command -> Stream.of(command.eventId(), "PLACE:" + command.orderId()))
                    .filter(processed::containsKey).collect(Collectors.toSet());
            FilteredBatch filtered = CommandFilter.select(batch, known);
            List<OrderCommand> accepted = filtered.accepted();
            EngineResult result = accepted.isEmpty() ? NO_RESULT : engine.apply(accepted, processed.size() + 1);
            accepted.forEach(command -> processed.put(command.eventId(), processed.size() + 1L));
            added.addAll(result.postings());
            postings.addAll(added);
            return new Settled(filtered, result, added);
        }

        private List<Posting> holdNewOrders(List<OrderCommand> batch) {
            List<Posting> holds = new ArrayList<>();
            for (OrderCommand command : batch) {
                if (command instanceof OrderCommand.Place place && terms.put(place.orderId(), place.terms()) == null) {
                    holds.add(Postings.hold(place.orderId(), place.terms()));
                }
            }
            return holds;
        }

        private void assertPriceIsWithinLimits(Trade trade) {
            OrderTerms maker = terms.get(trade.makerOrderId());
            OrderTerms taker = terms.get(trade.takerOrderId());
            OrderTerms buyer = maker.side() == Side.BUY ? maker : taker;
            OrderTerms seller = maker.side() == Side.BUY ? taker : maker;
            assertThat(trade.price()).as("%s", trade).isBetween(seller.limitPrice(), buyer.limitPrice());
        }
    }
}
