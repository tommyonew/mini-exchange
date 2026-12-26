package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.cancel;
import static dev.miniexchange.domain.matching.EngineCommands.place;
import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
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

    private record Settled(FilteredBatch filtered, EngineResult result) {
    }

    /** Does TX-2 for one partition. A map takes the place of the table processed_event. */
    private static final class EngineRun {
        private final Map<String, Long> processed = new HashMap<>();
        private final MatchingEngine engine = MatchingEngine.restore(PARTITION, List.of());
        private int batches;

        private Settled settle(List<OrderCommand> batch) {
            batches++;
            Set<String> known = batch.stream()
                    .flatMap(command -> Stream.of(command.eventId(), "PLACE:" + command.orderId()))
                    .filter(processed::containsKey).collect(Collectors.toSet());
            FilteredBatch filtered = CommandFilter.select(batch, known);
            List<OrderCommand> accepted = filtered.accepted();
            EngineResult result = accepted.isEmpty() ? NO_RESULT : engine.apply(accepted, processed.size() + 1);
            accepted.forEach(command -> processed.put(command.eventId(), processed.size() + 1L));
            return new Settled(filtered, result);
        }
    }
}
