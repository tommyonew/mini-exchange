package dev.miniexchange.proof.drill;

import static java.net.HttpURLConnection.HTTP_ACCEPTED;
import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_CREATED;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.HttpURLConnection.HTTP_UNAVAILABLE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.miniexchange.api.ErrorResponse;
import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Request;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import dev.miniexchange.proof.drill.OrderGenerator.Step;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;

/**
 * Sends orders and cancels, and writes every request and every reply to the journal, section 6.2. The address is asked
 * before each request, because a drill can move the traffic to a second service. The time limit covers the connection
 * and the whole reply. The pause is the time before a request is sent again, and between two looks of a held client.
 */
@RequiredArgsConstructor
public final class TrafficClient implements AutoCloseable {

    /** A reply without a field, or with null for a number, is unreadable. Otherwise its order id could be 0. */
    private static final ObjectMapper JSON = JsonMapper.builder().addModule(new JavaTimeModule())
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

    private static final Set<Integer> STORED = Set.of(HTTP_OK, HTTP_CREATED, HTTP_ACCEPTED);

    /** It repeats a request by itself only when it got no connection. Then nothing was sent. */
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final List<Future<?>> running = new ArrayList<>();
    private final CountDownLatch ended = new CountDownLatch(1);

    private final Supplier<URI> address;
    private final ClientJournal journal;
    private final Duration timeLimit;
    private final Duration pause;
    private volatile boolean held;

    /** Each generator gets its own thread. The traffic goes on until close. */
    public void start(List<OrderGenerator> clients) {
        clients.forEach(steps -> running.add(threads.submit(() -> {
            sendAll(steps);
            return steps;
        })));
    }

    /** While the clients are held, they send nothing new. A request without an answer is still repeated. */
    void hold(boolean held) {
        this.held = held;
    }

    /**
     * Ends the traffic. It waits for the last replies, at most for one time limit, so no request is under way after
     * it. It throws the error of a client that failed.
     */
    @Override
    public void close() throws InterruptedException, ExecutionException {
        ended.countDown();
        threads.shutdown();
        for (Future<?> client : running) {
            client.get();
        }
    }

    private void sendAll(OrderGenerator steps) throws InterruptedException {
        Map<PlaceOrderRequest, Long> orderIds = new HashMap<>();
        while (ended.getCount() > 0) {
            if (held) {
                ended.await(pause.toMillis(), TimeUnit.MILLISECONDS);
            } else {
                sendNext(steps.next(), orderIds);
            }
        }
    }

    /** An order that was refused has no id, so its cancel is left out. */
    private void sendNext(Step step, Map<PlaceOrderRequest, Long> orderIds) throws InterruptedException {
        if (!step.cancel() && send(new Place(step.order())) instanceof Stored stored) {
            orderIds.put(step.order(), stored.order().orderId());
        } else if (step.cancel() && orderIds.containsKey(step.order())) {
            send(new Cancel(step.order(), orderIds.get(step.order())));
        }
    }

    /** After a missing reply or a 500 it sends the same request again, section 5.2, until the traffic ends. */
    public Reply send(Request request) throws InterruptedException {
        Reply reply = sendOnce(request);
        while (reply instanceof Unknown && !ended.await(pause.toMillis(), TimeUnit.MILLISECONDS)) {
            reply = sendOnce(request);
        }
        return reply;
    }

    /** Whatever happens, the request gets a reply in the journal. A request without one is still under way. */
    private Reply sendOnce(Request request) throws InterruptedException {
        int number = journal.write(request);
        Reply reply = new Unknown("The client failed");
        try {
            reply = waitForReply(request);
        } finally {
            journal.write(number, reply);
        }
        return reply;
    }

    private Reply waitForReply(Request request) throws InterruptedException {
        CompletableFuture<HttpResponse<String>> answer = http.sendAsync(toHttp(request), BodyHandlers.ofString());
        try {
            return meaningOf(answer.get(timeLimit.toMillis(), TimeUnit.MILLISECONDS));
        } catch (ExecutionException e) {
            return new Unknown("No reply: " + e.getCause());
        } catch (TimeoutException e) {
            answer.cancel(true);
            return new Unknown("No reply within " + timeLimit);
        }
    }

    private HttpRequest toHttp(Request request) {
        boolean cancel = request instanceof Cancel;
        String path = cancel ? "/api/v1/orders/" + ((Cancel) request).orderId() + "/cancel" : "/api/v1/orders";
        String body = cancel ? "" : JSON.valueToTree(request.order()).toString();
        return HttpRequest.newBuilder(address.get().resolve(path)).header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString(body)).build();
    }

    /** Section 5.2. A body that is not from the exchange proves nothing, whatever the status says. */
    private static Reply meaningOf(HttpResponse<String> response) {
        int status = response.statusCode();
        Optional<Reply> known = Optional.empty();
        if (STORED.contains(status)) {
            known = parse(response.body(), OrderResponse.class).map(Stored::new);
        } else if (status == HTTP_UNAVAILABLE || status >= HTTP_BAD_REQUEST && status < HTTP_INTERNAL_ERROR) {
            known = parse(response.body(), ErrorResponse.class).map(error -> new Refused(status, error.code()));
        }
        return known.orElseGet(() -> new Unknown("Status " + status + " with the body " + response.body()));
    }

    private static <T> Optional<T> parse(String body, Class<T> type) {
        try {
            return Optional.ofNullable(JSON.readValue(body, type));
        } catch (JsonProcessingException e) {
            return Optional.empty();
        }
    }
}
