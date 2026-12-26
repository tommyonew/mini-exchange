package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Correct data for the tests of the replay itself. Each test plants one error in it and expects exactly its
 * differences. Every change is committed, because the replay reads in its own transaction. The next test empties the
 * tables.
 */
abstract class ReplayCheckSetup extends IntegrationTest {

    static final long ALICE = 7;
    static final long BOB = 8;

    @Autowired
    ExchangeSteps steps;

    @Autowired
    private OrderCommandCodec codec;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    TransactionTemplate transaction;

    private RunEngineUseCase engine;
    ReplayCheck replay;
    long filledSell;
    long filledBuy;
    long partlyFilledBuy;
    long sellBelowTheBuy;
    long cancelledSell;
    long waitingBuy;

    /**
     * ALFA belongs to partition 0. Its commands get the numbers 1 to 7, and the last order still waits. Number 3 is a
     * cancel that comes too late, so it changes nothing.
     */
    @BeforeEach
    void tradeWithTheUseCases() {
        engine = new RunEngineService(claimPartition, settleBatch, clock);
        replay = new ReplayCheck(jdbc.getDataSource());
        steps.deposit(ALICE, "IDR", 2_000_000);
        steps.deposit(BOB, "ALFA", 300);
        filledSell = place(BOB, Side.SELL, 9_000, 100);
        filledBuy = place(ALICE, Side.BUY, 9_100, 100);
        steps.requestCancel(filledSell);
        partlyFilledBuy = place(ALICE, Side.BUY, 8_000, 100);
        sellBelowTheBuy = place(BOB, Side.SELL, 7_900, 40);
        cancelledSell = place(BOB, Side.SELL, 9_500, 50);
        steps.requestCancel(cancelledSell);
        settleTheCommandsOfTheOutbox();
        waitingBuy = place(ALICE, Side.BUY, 8_000, 5);

        assertThat(rows("event_id, partition_id, seq", "processed_event ORDER BY seq")).containsExactly(
                "PLACE:" + filledSell + " 0 1", "PLACE:" + filledBuy + " 0 2", "CANCEL:" + filledSell + " 0 3",
                "PLACE:" + partlyFilledBuy + " 0 4", "PLACE:" + sellBelowTheBuy + " 0 5",
                "PLACE:" + cancelledSell + " 0 6", "CANCEL:" + cancelledSell + " 0 7");
        assertThat(replay.replay()).as("before the planted error").isEmpty();
    }

    /** The triggers would refuse most of these errors. */
    final void change(String sql, Object... values) {
        transaction.executeWithoutResult(open -> {
            jdbc.execute("SET LOCAL session_replication_role = replica");
            assertThat(jdbc.update(sql, values)).as("rows changed by %s", sql).isEqualTo(1);
        });
    }

    final long place(long accountId, Side side, long limitPrice, long quantity) {
        long number = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return steps.placeOrder("order-" + number, new OrderTerms(accountId, "ALFA", side, limitPrice, quantity))
                .order().orderId();
    }

    /** What the relay and the consumer do. The engine skips the commands that it has processed before. */
    final void settleTheCommandsOfTheOutbox() {
        engine.execute(0, rows("payload", "outbox ORDER BY id").stream().map(codec::read).toList());
    }

    final List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
