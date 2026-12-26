package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.in.BatchOutcome;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.PartitionClaim;
import dev.miniexchange.application.port.in.SettleBatchCommand;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.domain.exception.PartitionFencedException;
import dev.miniexchange.domain.matching.LiveOrder;
import dev.miniexchange.domain.matching.MatchingEngine;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.domain.order.Trade;
import dev.miniexchange.support.IntegrationTest.TestClock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** When an engine is built, kept and dropped. RunEngineIT shows the same with the real database. */
@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class RunEngineServiceTest {

    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final OrderCommand SELL = place(11, Side.SELL);
    private static final OrderCommand BUY = place(12, Side.BUY);
    private static final BatchOutcome ONE_RESTS = new BatchOutcome(1, 0, 0, 0);
    private static final BatchOutcome ONE_TRADES = new BatchOutcome(1, 1, 0, 0);

    /** The first claim finds an empty book. The second one finds the sell order, which got the number 1. */
    private static final PartitionClaim FIRST_CLAIM = new PartitionClaim(6, List.of());
    private static final PartitionClaim SECOND_CLAIM = new PartitionClaim(7, List.of(liveSell(11)));

    @Mock
    private ClaimPartitionUseCase claimPartition;

    @Mock
    private SettleBatchUseCase settleBatch;

    private final TestClock clock = new TestClock();

    private RunEngineService service;

    @BeforeEach
    void startWithoutAnEngine() {
        service = new RunEngineService(claimPartition, settleBatch, clock);
        lenient().when(claimPartition.execute(anyInt())).thenReturn(FIRST_CLAIM, SECOND_CLAIM);
        lenient().when(settleBatch.execute(any())).thenReturn(ONE_RESTS);
    }

    @Test
    void should_claim_once_when_batches_follow_each_other() {
        when(settleBatch.execute(any())).thenReturn(ONE_RESTS, ONE_TRADES);

        assertThat(service.execute(2, List.of(SELL))).isEqualTo(ONE_RESTS);
        assertThat(service.execute(2, List.of(BUY))).isEqualTo(ONE_TRADES);

        verify(claimPartition).execute(2);
        List<SettleBatchCommand> batches = settledBatches(2);
        MatchingEngine engine = batches.get(0).engine();
        assertThat(batches).containsExactly(
                new SettleBatchCommand(2, 6, List.of(SELL), engine),
                new SettleBatchCommand(2, 6, List.of(BUY), engine));
    }

    @Test
    void should_build_the_book_from_the_live_orders_when_there_is_no_engine() {
        when(claimPartition.execute(2)).thenReturn(SECOND_CLAIM);

        service.execute(2, List.of(BUY));

        List<SettleBatchCommand> batches = settledBatches(1);
        assertThat(batches).extracting(SettleBatchCommand::epoch).containsExactly(7L);
        assertThat(batches.get(0).engine().apply(List.of(BUY), 2).trades())
                .containsExactly(new Trade(2, 2, 1, "ALFA", 11, 12, 9_000, 100));
    }

    /** The book in memory may be ahead of the database, so the next batch needs a new one. */
    @ParameterizedTest
    @MethodSource("errors")
    void should_drop_engine_and_claim_again_when_batch_failed(Throwable error) {
        when(settleBatch.execute(any())).thenThrow(error).thenReturn(ONE_TRADES);
        assertThatThrownBy(() -> service.execute(2, List.of(BUY)));

        assertThat(service.execute(2, List.of(BUY))).isEqualTo(ONE_TRADES);

        verify(claimPartition, times(2)).execute(2);
        List<SettleBatchCommand> batches = settledBatches(2);
        assertThat(batches).extracting(SettleBatchCommand::epoch).containsExactly(6L, 7L);
        assertThat(batches.get(1).engine().apply(List.of(BUY), 2).trades()).hasSize(1);
    }

    @ParameterizedTest
    @MethodSource("errors")
    void should_throw_the_error_on(Throwable error) {
        when(settleBatch.execute(any())).thenThrow(error);

        assertThatThrownBy(() -> service.execute(2, List.of(SELL))).isSameAs(error);
    }

    @Test
    void should_claim_again_when_claim_failed() {
        IllegalStateException error = new IllegalStateException("planted");
        when(claimPartition.execute(2)).thenThrow(error).thenReturn(SECOND_CLAIM);
        assertThatThrownBy(() -> service.execute(2, List.of(BUY))).isSameAs(error);

        service.execute(2, List.of(BUY));

        assertThat(settledBatches(1)).extracting(SettleBatchCommand::epoch).containsExactly(7L);
    }

    /** The book refuses an order that it already has. */
    @Test
    void should_claim_again_when_book_could_not_be_built() {
        PartitionClaim brokenClaim = new PartitionClaim(6, List.of(liveSell(11), liveSell(11)));
        when(claimPartition.execute(2)).thenReturn(brokenClaim, SECOND_CLAIM);
        assertThatThrownBy(() -> service.execute(2, List.of(BUY))).isInstanceOf(IllegalStateException.class);

        service.execute(2, List.of(BUY));

        assertThat(settledBatches(1)).extracting(SettleBatchCommand::epoch).containsExactly(7L);
    }

    /** Trap T18. Each batch waits a moment for the other one. They can only meet when both are inside. */
    @RepeatedTest(50)
    void should_run_one_batch_at_a_time_when_two_threads_share_a_partition() {
        CyclicBarrier start = new CyclicBarrier(2);
        CyclicBarrier bothInside = new CyclicBarrier(2);
        AtomicBoolean met = new AtomicBoolean();
        when(settleBatch.execute(any())).thenAnswer(batch -> {
            if (meet(bothInside, Duration.ofMillis(20))) {
                met.set(true);
            }
            return ONE_RESTS;
        });
        Supplier<BatchOutcome> run = () -> {
            meet(start, LIMIT);
            return service.execute(2, List.of(SELL));
        };

        CompletableFuture<BatchOutcome> first = CompletableFuture.supplyAsync(run);
        CompletableFuture<BatchOutcome> second = CompletableFuture.supplyAsync(run);

        assertThat(first).succeedsWithin(LIMIT).isEqualTo(ONE_RESTS);
        assertThat(second).succeedsWithin(LIMIT).isEqualTo(ONE_RESTS);
        assertThat(met).as("two batches ran at the same time").isFalse();
        verify(claimPartition).execute(2);
    }

    /** The batch of partition 0 stays inside until the one of partition 1 has finished. */
    @Test
    void should_not_wait_when_threads_use_different_partitions() {
        CyclicBarrier firstIsInside = new CyclicBarrier(2);
        CyclicBarrier secondHasFinished = new CyclicBarrier(2);
        when(settleBatch.execute(any())).thenAnswer(batch -> {
            if (batch.<SettleBatchCommand>getArgument(0).partitionId() == 0) {
                meet(firstIsInside, LIMIT);
                meet(secondHasFinished, LIMIT.multipliedBy(2));
            }
            return ONE_RESTS;
        });
        CompletableFuture<BatchOutcome> first =
                CompletableFuture.supplyAsync(() -> service.execute(0, List.of(SELL)));
        assertThat(meet(firstIsInside, LIMIT)).as("the first batch is inside").isTrue();

        assertThat(CompletableFuture.supplyAsync(() -> service.execute(1, List.of(BUY))))
                .succeedsWithin(LIMIT).isEqualTo(ONE_RESTS);

        assertThat(first).as("the first batch").isNotDone();
        assertThat(meet(secondHasFinished, LIMIT)).as("the first batch was still inside").isTrue();
        assertThat(first).succeedsWithin(LIMIT).isEqualTo(ONE_RESTS);
    }

    /** The first call fails in the claim, the second one in the batch. A thread can always enter its own lock again. */
    @Test
    void should_let_another_thread_in_when_claim_and_batch_failed() {
        when(claimPartition.execute(2)).thenThrow(new StackOverflowError("planted")).thenReturn(SECOND_CLAIM);
        when(settleBatch.execute(any())).thenThrow(new StackOverflowError("planted")).thenReturn(ONE_TRADES);
        assertThatThrownBy(() -> service.execute(2, List.of(BUY)));
        assertThatThrownBy(() -> service.execute(2, List.of(BUY)));

        assertThat(CompletableFuture.supplyAsync(() -> service.execute(2, List.of(BUY))))
                .succeedsWithin(LIMIT).isEqualTo(ONE_TRADES);
    }

    @Test
    void should_log_the_new_engine_when_it_was_built(CapturedOutput output) {
        when(claimPartition.execute(2)).thenAnswer(claim -> {
            clock.set(clock.instant().plusMillis(250));
            return SECOND_CLAIM;
        });

        service.execute(2, List.of(BUY));
        service.execute(2, List.of(BUY));

        assertThat(output).containsOnlyOnce("Partition 2 has a new engine in epoch 7: 1 live orders, 250 ms");
    }

    @Test
    void should_log_the_batch_when_it_was_settled(CapturedOutput output) {
        when(settleBatch.execute(any())).thenAnswer(batch -> {
            assertThat(output).as("the log before the commit").doesNotContain("settled");
            return new BatchOutcome(1, 0, 1, 0);
        });

        service.execute(2, List.of(SELL, BUY));

        assertThat(output).containsOnlyOnce("Partition 2 settled a batch in epoch 6: [PLACE:11, PLACE:12], "
                + "BatchOutcome[processed=1, trades=0, duplicates=1, tooEarly=0]");
    }

    @Test
    void should_not_log_the_batch_when_nothing_was_processed(CapturedOutput output) {
        when(settleBatch.execute(any())).thenReturn(new BatchOutcome(0, 0, 1, 1));

        service.execute(2, List.of(SELL, BUY));

        assertThat(output).doesNotContain("settled");
    }

    /** The consumer logs each error once. */
    @Test
    void should_not_log_the_error_when_batch_failed(CapturedOutput output) {
        when(settleBatch.execute(any())).thenThrow(new IllegalStateException("planted"));

        assertThatThrownBy(() -> service.execute(2, List.of(SELL)));

        assertThat(output).doesNotContain("planted").doesNotContain("settled");
    }

    /** False when the other thread does not come in time. */
    private static boolean meet(CyclicBarrier barrier, Duration limit) {
        try {
            barrier.await(limit.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException | BrokenBarrierException e) {
            return false;
        } catch (InterruptedException e) {
            throw new IllegalStateException("The test was stopped", e);
        }
    }

    private static List<Throwable> errors() {
        return List.of(new IllegalStateException("planted"), new PartitionFencedException("planted"),
                new StackOverflowError("planted"));
    }

    private List<SettleBatchCommand> settledBatches(int number) {
        ArgumentCaptor<SettleBatchCommand> batches = ArgumentCaptor.forClass(SettleBatchCommand.class);
        verify(settleBatch, times(number)).execute(batches.capture());
        return batches.getAllValues();
    }

    private static OrderCommand place(long orderId, Side side) {
        return new OrderCommand.Place("PLACE:" + orderId, orderId, terms(side));
    }

    private static LiveOrder liveSell(long orderId) {
        return new LiveOrder(orderId, terms(Side.SELL), 0, 1);
    }

    private static OrderTerms terms(Side side) {
        return new OrderTerms(side == Side.BUY ? 7 : 8, "ALFA", side, 9_000, 100);
    }
}
