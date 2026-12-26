package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import dev.miniexchange.application.port.out.CountBacklogPort;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BacklogGuardTest {

    private static final ExchangeSettings SETTINGS = new ExchangeSettings(500, Duration.ofMinutes(5), 20_000);

    private static final int ROUNDS = 50;
    private static final int READERS = 2;

    private final CountBacklogPort orders = mock(CountBacklogPort.class);
    private final BacklogGuard guard = new BacklogGuard(orders, SETTINGS);

    /** Daemon threads, because a reader that never sees the new count never ends. */
    private final ExecutorService readers = Executors.newFixedThreadPool(READERS, task -> {
        Thread reader = new Thread(task);
        reader.setDaemon(true);
        return reader;
    });

    @AfterEach
    void stopReaders() {
        readers.shutdownNow();
    }

    @ParameterizedTest
    @CsvSource({"0, false", "19999, false", "20000, true", "20001, true", "3000000000, true"})
    void should_be_full_when_twenty_thousand_orders_wait(long waiting, boolean full) {
        when(orders.countWaiting()).thenReturn(waiting);

        guard.recount();

        assertThat(guard.waiting()).isEqualTo(waiting);
        assertThat(guard.isFull()).isEqualTo(full);
    }

    @Test
    void should_have_room_again_when_the_next_count_is_lower() {
        when(orders.countWaiting()).thenReturn(20_000L, 19_999L);
        guard.recount();
        assertThat(guard.isFull()).isTrue();

        guard.recount();

        assertThat(guard.isFull()).isFalse();
    }

    @Test
    void should_keep_the_last_count_when_counting_fails() {
        when(orders.countWaiting()).thenReturn(20_000L).thenThrow(new IllegalStateException("The database is down"));
        guard.recount();

        assertThatThrownBy(guard::recount).hasMessage("The database is down");

        assertThat(guard.waiting()).isEqualTo(20_000);
        assertThat(guard.isFull()).isTrue();
    }

    @Test
    void should_not_count_when_somebody_only_asks() {
        assertThat(guard.isFull()).isFalse();
        assertThat(guard.waiting()).isZero();

        verifyNoInteractions(orders);
    }

    /**
     * The timer writes and the requests read. A plain field fails here, because Java then reads it only once after it
     * has compiled the loop. The wait before the count gives it the time to do so.
     */
    @Test
    void should_show_the_new_count_to_every_thread_when_the_timer_counted() throws Exception {
        for (int round = 1; round <= ROUNDS; round++) {
            BacklogGuard shared = new BacklogGuard(() -> 20_000, SETTINGS);
            CyclicBarrier start = new CyclicBarrier(READERS + 1);
            List<Future<Boolean>> answers = IntStream.range(0, READERS)
                    .mapToObj(reader -> readers.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        return readUntilFull(shared);
                    }))
                    .toList();
            start.await(10, TimeUnit.SECONDS);
            assertThat(answers.get(0)).as("nothing was counted yet").failsWithin(Duration.ofMillis(50));

            shared.recount();

            assertThat(answers).as("readers of round %d", round)
                    .allSatisfy(answer -> assertThat(answer).succeedsWithin(Duration.ofSeconds(2)));
        }
    }

    private static boolean readUntilFull(BacklogGuard guard) {
        boolean full = guard.isFull();
        while (!full) {
            full = guard.isFull();
        }
        return true;
    }
}
