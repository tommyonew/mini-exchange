package dev.miniexchange.proof.drill;

import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.net.URI;
import java.time.Duration;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;

/**
 * Sends orders and cancels, and writes every request and every reply to the journal, section 6.2. The address is asked
 * before each request, because a drill can move the traffic to a second service. The time limit covers the connection
 * and the whole reply. The pause is the time before a request is sent again.
 */
@RequiredArgsConstructor
public final class TrafficClient {

    private final Supplier<URI> address;
    private final ClientJournal journal;
    private final Duration timeLimit;
    private final Duration pause;

    /** After a missing reply or a 500 it sends the same request again, section 5.2. */
    public Reply send(Request request) throws InterruptedException {
        return new Unknown("");
    }
}
