package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

class ClientJournalTest {

    private static final int CLIENTS = 8;
    private static final int REQUESTS_OF_ONE_CLIENT = 200;

    private final ClientJournal journal = new ClientJournal();

    @Test
    void should_show_a_request_without_reply_until_the_reply_is_written() {
        int first = journal.write(request("a-1"));
        int second = journal.write(request("a-2"));
        journal.write(second, new Refused(422, "INSUFFICIENT_FUNDS"));

        assertThat(journal.exchanges()).containsExactly(
                new Exchange(request("a-1"), Optional.empty()),
                new Exchange(request("a-2"), Optional.of(new Refused(422, "INSUFFICIENT_FUNDS"))));

        journal.write(first, new Unknown("no reply"));

        assertThat(journal.exchanges()).containsExactly(
                new Exchange(request("a-1"), Optional.of(new Unknown("no reply"))),
                new Exchange(request("a-2"), Optional.of(new Refused(422, "INSUFFICIENT_FUNDS"))));
    }

    /** The reply names its request, so the test also sees a reply that went to the request of another thread. */
    @RepeatedTest(50)
    void should_lose_nothing_when_eight_clients_write_at_the_same_time() throws Exception {
        CyclicBarrier start = new CyclicBarrier(CLIENTS);
        ExecutorService threads = Executors.newFixedThreadPool(CLIENTS);
        List<Future<?>> clients = new ArrayList<>();
        for (int client = 0; client < CLIENTS; client++) {
            String name = "client-" + client + "-";
            clients.add(threads.submit(() -> {
                writeAll(name, start);
                return name;
            }));
        }
        threads.shutdown();
        for (Future<?> client : clients) {
            client.get(60, TimeUnit.SECONDS);
        }

        List<Exchange> exchanges = journal.exchanges();
        assertThat(exchanges).hasSize(1600);
        assertThat(exchanges.stream().map(exchange -> exchange.request().order().clientOrderId()).distinct())
                .hasSize(1600);
        assertThat(exchanges).allSatisfy(exchange -> assertThat(exchange.reply())
                .contains(new Unknown(exchange.request().order().clientOrderId())));
    }

    private void writeAll(String name, CyclicBarrier start) throws Exception {
        start.await(60, TimeUnit.SECONDS);
        for (int i = 0; i < REQUESTS_OF_ONE_CLIENT; i++) {
            Reply reply = new Unknown(name + i);
            journal.write(journal.write(request(name + i)), reply);
        }
    }

    private static Place request(String clientOrderId) {
        return new Place(new PlaceOrderRequest(7L, clientOrderId, "ALFA", OrderSide.BUY, 9100L, 100L));
    }
}
