package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.drill.JournalCheck.Finding;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * The client and the checks against the real service. If the client could not read its replies, every reply would be
 * unknown, and the checks would stay silent for ever. The engine does not run here, so all orders stay ACCEPTED.
 */
@Timeout(120)
class TrafficClientIT extends IntegrationTest {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    private final ClientJournal journal = new ClientJournal();
    private final JournalCheck check = new JournalCheck(journal, () -> Database.read(jdbc.getDataSource()));

    @LocalServerPort
    private int port;

    @Autowired
    private ExchangeSteps steps;

    private TrafficClient client;

    @BeforeEach
    void openAccounts() {
        OrderGenerator.deposits().forEach(deposit ->
                steps.deposit(deposit.accountId(), deposit.asset(), deposit.amount()));
        client = new TrafficClient(() -> URI.create("http://127.0.0.1:" + port), journal, LIMIT, Duration.ZERO);
    }

    /** Account 1 has 1,000,000 rupiah. The first order holds 910,000 of them. */
    @Test
    void should_understand_the_replies_of_the_service() throws Exception {
        PlaceOrderRequest order = order("a-1", 100);

        Reply created = client.send(new Place(order));
        Reply repeated = client.send(new Place(order));
        long orderId = jdbc.queryForObject("SELECT id FROM orders", Long.class);
        Reply cancelled = client.send(new Cancel(order, orderId));

        assertThat(List.of(created, repeated, cancelled)).allSatisfy(reply -> assertThat(reply)
                .isInstanceOfSatisfying(Stored.class, stored -> {
                    assertThat(stored.order().orderId()).isEqualTo(orderId);
                    assertThat(stored.order().clientOrderId()).isEqualTo("a-1");
                }));
        assertThat(client.send(new Place(order("a-1", 50)))).isEqualTo(new Refused(409, "CLIENT_ORDER_ID_REUSED"));
        assertThat(client.send(new Place(order("a-2", 100)))).isEqualTo(new Refused(422, "INSUFFICIENT_FUNDS"));
        assertThat(check.checkBeforeDraining()).isEmpty();
        assertThatThrownBy(check::checkAfterDraining).hasMessageContaining("pending commands: 2");
    }

    @Test
    void should_stay_silent_after_real_traffic_and_find_an_order_that_was_deleted() throws Exception {
        client.start(IntStream.range(0, 8).mapToObj(number -> new OrderGenerator(22, number)).toList());
        await().atMost(LIMIT).until(() -> journal.exchanges().size() >= 400);
        client.close();

        assertThat(check.checkBeforeDraining()).isEmpty();

        long lost = jdbc.queryForObject("SELECT max(id) FROM orders", Long.class);
        jdbc.update("DELETE FROM outbox WHERE order_id = ?", lost);
        jdbc.update("DELETE FROM orders WHERE id = ?", lost);

        assertThat(check.checkBeforeDraining()).extracting(Finding::check).containsExactly("C1");
    }

    private static PlaceOrderRequest order(String clientOrderId, long quantity) {
        return new PlaceOrderRequest(1L, clientOrderId, "ALFA", OrderSide.BUY, 9_100L, quantity);
    }
}
