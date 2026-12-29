package dev.miniexchange.proof.drill;

import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** The requests that are under way when the failure of a drill comes, and what the clients are told after it. */
final class OpenRequests {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    private final ClientJournal journal;
    private final List<Integer> open;

    /** All requests before this one had their reply before the failure. */
    private final int firstOpen;

    /** Looks at the journal now. */
    OpenRequests(ClientJournal journal) {
        this.journal = journal;
        List<Exchange> before = journal.exchanges();
        open = IntStream.range(0, before.size())
                .filter(number -> before.get(number).reply().isEmpty()).boxed().toList();
        firstOpen = open.stream().findFirst().orElse(before.size());
    }

    static void awaitFirstConfirmedOrder(ClientJournal journal) {
        await("the first confirmed order").atMost(LIMIT).until(() -> journal.exchanges().stream()
                .anyMatch(exchange -> exchange.reply().filter(Stored.class::isInstance).isPresent()));
    }

    /** Those that have no reply until now. */
    long countStillOpen() {
        List<Exchange> now = journal.exchanges();
        return open.stream().filter(number -> now.get(number).reply().isEmpty()).count();
    }

    /** True when no client waits for a reply from before the failure, and each repeat has its answer. */
    boolean areAnswered() {
        List<Exchange> now = journal.exchanges();
        return open.stream().allMatch(number -> now.get(number).reply().isPresent())
                && findAnswered().containsAll(findCutOff());
    }

    /** Those that got no reply because of the failure. */
    Set<Request> findCutOff() {
        List<Exchange> now = journal.exchanges();
        return open.stream().map(now::get).filter(exchange -> exchange.reply().filter(OpenRequests::isCutOff)
                .isPresent()).map(Exchange::request).collect(Collectors.toSet());
    }

    /** Without a connection, a request was not sent. */
    private static boolean isCutOff(Reply reply) {
        return reply instanceof Unknown unknown && !unknown.reason().contains("ConnectException");
    }

    /** The different requests that got no reply since the failure or an error, also those that came later. */
    Set<Request> findFailed() {
        return find(Unknown.class::isInstance);
    }

    /** This needs a service that is ready, because the clients send these requests again until they get an answer. */
    void awaitAnswers(Set<Request> requests) {
        await("an answer to each of " + requests).atMost(LIMIT)
                .until(() -> findAnswered().containsAll(requests));
    }

    private Set<Request> findAnswered() {
        return find(reply -> !(reply instanceof Unknown));
    }

    private Set<Request> find(Predicate<Reply> which) {
        return journal.exchanges().stream().skip(firstOpen)
                .filter(exchange -> exchange.reply().filter(which).isPresent())
                .map(Exchange::request).collect(Collectors.toSet());
    }

    /** The orders that were accepted after this time. The service and the drill have the same clock. */
    static long countConfirmedSince(ClientJournal journal, Instant begin) {
        return journal.exchanges().stream().flatMap(exchange -> exchange.reply().stream())
                .filter(Stored.class::isInstance).map(reply -> ((Stored) reply).order())
                .filter(order -> order.acceptedAt().isAfter(begin)).map(OrderResponse::orderId).distinct().count();
    }
}
