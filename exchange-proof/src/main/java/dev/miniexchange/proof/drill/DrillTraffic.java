package dev.miniexchange.proof.drill;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import lombok.RequiredArgsConstructor;

/** The clients of a round, section 6.3. The address is asked before each request. */
@RequiredArgsConstructor
final class DrillTraffic {

    private static final int CLIENTS = 8;

    /** Longer than the 3 seconds after which the service answers 500, when it gets no connection to PostgreSQL. */
    private static final Duration REPLY_LIMIT = Duration.ofSeconds(5);
    private static final Duration PAUSE = Duration.ofMillis(100);

    private final List<TrafficClient> groups = new ArrayList<>();
    private final Supplier<URI> address;
    private final ClientJournal journal;
    private final long seed;

    /** Starts eight new clients, because each client makes its order ids by counting from 1. */
    void resume() {
        int first = groups.size() * CLIENTS;
        TrafficClient clients = new TrafficClient(address, journal, REPLY_LIMIT, PAUSE);
        groups.add(clients);
        clients.start(IntStream.range(first, first + CLIENTS)
                .mapToObj(number -> new OrderGenerator(seed, number)).toList());
    }

    /** Only for the clients that were started last. */
    void hold(boolean held) {
        groups.get(groups.size() - 1).hold(held);
    }

    /** Ends all clients, also when some have failed. It throws the first error, with the later ones as suppressed. */
    void pause() throws ExecutionException, InterruptedException {
        closeAll(groups);
    }

    /** Java closes the last group also when the block before has failed, and then it keeps both errors. */
    private static void closeAll(List<TrafficClient> groups) throws ExecutionException, InterruptedException {
        if (!groups.isEmpty()) {
            int last = groups.size() - 1;
            try (TrafficClient clients = groups.get(last)) {
                closeAll(groups.subList(0, last));
            }
        }
    }
}
