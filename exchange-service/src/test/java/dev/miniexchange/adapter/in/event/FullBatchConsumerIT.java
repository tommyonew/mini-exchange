package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.Side;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Commands that wait in Kafka go into the engine together, up to 20 in one transaction (section 5.4). In each test,
 * all of them are there before the listener starts. So one poll finds them all.
 */
class FullBatchConsumerIT extends ConsumerIntegrationTest {

    /** The last sequence number of each transaction of partition 0 that has come to its last statement. */
    private final List<Long> lastNumbers = new CopyOnWriteArrayList<>();

    @BeforeEach
    void writeDownTheLastNumbers() {
        lastStep = this::writeDownTheLastNumber;
    }

    private Object writeDownTheLastNumber(InvocationOnMock call) throws Throwable {
        lastNumbers.add(call.getArgument(1));
        return call.callRealMethod();
    }

    /** All at one price. So the sequence number alone gives each order its place in the queue. */
    @Test
    void should_settle_twenty_commands_in_one_transaction_when_more_are_waiting() {
        List<Long> waiting = IntStream.range(0, 21).mapToObj(i -> place(ALICE, "ALFA", Side.BUY, 100, 1)).toList();
        relay.execute();

        startListener();
        awaitThatPartition0IsRead();

        assertThat(lastNumbers).containsExactly(20L, 21L);
        assertThat(orders()).containsExactlyElementsOf(IntStream.range(0, 21)
                .mapToObj(i -> waiting.get(i) + " OPEN 0 " + (i + 1)).toList());
    }

    /** The sweeper sends an unreadable command again. The two orders around it must not wait for that. */
    @Test
    void should_settle_the_commands_around_it_when_an_unreadable_message_is_in_the_middle() throws Exception {
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        relay.execute();
        kafka.send("order-command", 0, "ALFA", "no JSON").get(60, TimeUnit.SECONDS);
        long buy = place(ALICE, "ALFA", Side.BUY, 9_000, 40);
        relay.execute();
        double unreadable = commands("unreadable");

        startListener();
        awaitThatPartition0IsRead();

        assertThat(lastNumbers).containsExactly(2L);
        assertThat(commands("unreadable") - unreadable).isEqualTo(1);
        assertThat(orders()).containsExactly(sell + " PARTIALLY_FILLED 40 1", buy + " FILLED 40 2");
        assertThat(balances()).contains("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
    }

    /** Only the last step fails, so the first two tries have written everything and have taken it back. */
    @Test
    void should_acknowledge_nothing_and_settle_the_same_when_a_full_batch_fails_twice() throws Exception {
        lastStep = call -> {
            writeDownTheLastNumber(call);
            throw new IllegalStateException("planted");
        };
        List<Long> sells = IntStream.range(0, 10).mapToObj(i -> place(BOB, "ALFA", Side.SELL, 9_000, 10)).toList();
        List<Long> buys = IntStream.range(0, 10).mapToObj(i -> place(ALICE, "ALFA", Side.BUY, 9_000, 10)).toList();
        relay.execute();

        startListener();
        awaitBatchesOfPartition0(2);
        assertThat(messagesToDeliver()).isEqualTo(20);
        assertThat(processedEvents()).isEmpty();
        assertThat(trades()).isEmpty();
        lastStep = this::writeDownTheLastNumber;
        awaitThatPartition0IsRead();

        assertThat(lastNumbers).hasSizeGreaterThan(2).containsOnly(20L);
        assertThat(trades()).containsExactlyElementsOf(IntStream.range(0, 10)
                .mapToObj(i -> "%d 1 ALFA %d %d 9000 10".formatted(11 + i, sells.get(i), buys.get(i))).toList());
        assertThat(balances()).containsExactly(
                "0 ALFA -100 0", "0 IDR -1000000 0",
                "7 ALFA 100 0", "7 IDR 100000 0",
                "8 ALFA 0 0", "8 IDR 900000 0");
    }

    /** The error comes right after the commit of TX-2. For Kafka, this is the same as a crash at K6. */
    @Test
    void should_skip_the_whole_batch_when_it_was_stored_but_not_acknowledged() {
        lastStep = call -> {
            lastStep = this::writeDownTheLastNumber;
            failAfterTheCommit();
            return writeDownTheLastNumber(call);
        };
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        long firstBuy = place(ALICE, "ALFA", Side.BUY, 9_000, 40);
        long secondBuy = place(ALICE, "ALFA", Side.BUY, 9_000, 30);
        relay.execute();
        double duplicates = commands("duplicate");

        startListener();
        awaitThatPartition0IsRead();

        assertThat(lastNumbers).containsExactly(3L);
        assertThat(commands("duplicate") - duplicates).isEqualTo(3);
        assertThat(orders()).containsExactly(
                sell + " PARTIALLY_FILLED 70 1", firstBuy + " FILLED 40 2", secondBuy + " FILLED 30 3");
        assertThat(balances()).contains("7 ALFA 70 0", "7 IDR 370000 0", "8 ALFA 0 30", "8 IDR 630000 0");
    }

    private static void failAfterTheCommit() {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                throw new IllegalStateException("planted");
            }
        });
    }

    /** The relay has sent the first two twice, as after a crash at K3. A new order and its cancel come behind them. */
    @Test
    void should_settle_only_the_new_commands_when_copies_of_old_ones_are_in_the_batch() {
        long sell = place(BOB, "ALFA", Side.SELL, 9_000, 100);
        long firstBuy = place(ALICE, "ALFA", Side.BUY, 9_000, 40);
        relay.execute();
        jdbc.update("UPDATE outbox SET published_at = NULL");
        long secondBuy = place(ALICE, "ALFA", Side.BUY, 8_900, 30);
        cancel(secondBuy);
        relay.execute();
        double duplicates = commands("duplicate");

        startListener();
        awaitThatPartition0IsRead();

        assertThat(lastNumbers).containsExactly(4L);
        assertThat(commands("duplicate") - duplicates).isEqualTo(2);
        assertThat(processedEvents()).containsExactly("PLACE:" + sell + " 0 1", "PLACE:" + firstBuy + " 0 2",
                "PLACE:" + secondBuy + " 0 3", "CANCEL:" + secondBuy + " 0 4");
        assertThat(orders()).containsExactly(
                sell + " PARTIALLY_FILLED 40 1", firstBuy + " FILLED 40 2", secondBuy + " CANCELLED 0 3");
        assertThat(balances()).contains("7 ALFA 40 0", "7 IDR 640000 0", "8 ALFA 0 60", "8 IDR 360000 0");
    }
}
