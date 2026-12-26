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
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** When an engine is built, kept and dropped. RunEngineIT shows the same with the real database. */
@ExtendWith(MockitoExtension.class)
class RunEngineServiceTest {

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
