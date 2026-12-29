package dev.miniexchange.proof.drill;

import static dev.miniexchange.proof.drill.FakeService.answer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What happens at the end of the traffic when clients have failed. No service runs in this test. */
@Timeout(180)
class DrillTrafficTest {

    private static final Duration LIMIT = Duration.ofSeconds(60);
    private static final URI NOBODY = URI.create("http://127.0.0.1:1");

    private final ClientJournal journal = new ClientJournal();
    private final DrillTraffic traffic = new DrillTraffic(this::findAddress, journal, 1);

    /** A client asks for the address before each request, and an error there ends it. */
    private volatile String error = "";

    private URI findAddress() {
        if (!error.isEmpty()) {
            throw new IllegalStateException(error);
        }
        return NOBODY;
    }

    @AfterEach
    void endAllClients() {
        error = "the test is over";
    }

    /** They would go on to send, and the checks of the journal need the end of all requests. */
    @Test
    void should_end_the_later_clients_when_the_first_ones_have_failed() {
        startClientsThatFail("first");
        error = "";
        traffic.resume();
        await("requests of the later clients").atMost(LIMIT).until(() -> journal.exchanges().size() > 16);

        assertThatThrownBy(traffic::pause).isInstanceOf(ExecutionException.class).hasRootCauseMessage("first");

        int requests = journal.exchanges().size();
        assertThat(journal.exchanges()).allMatch(exchange -> exchange.reply().isPresent());
        assertThatThrownBy(() -> await("one more request").atMost(Duration.ofSeconds(1))
                .until(() -> journal.exchanges().size() > requests)).isInstanceOf(ConditionTimeoutException.class);
    }

    @Test
    void should_keep_the_first_error_and_the_other_one_when_both_groups_have_failed() {
        startClientsThatFail("first");
        startClientsThatFail("second");

        assertThatThrownBy(traffic::pause).isInstanceOf(ExecutionException.class).hasRootCauseMessage("first")
                .satisfies(reason -> assertThat(reason.getSuppressed()).singleElement()
                        .satisfies(other -> assertThat(other).hasRootCauseMessage("second")));
    }

    /** Each client may have begun one more request at the moment of the hold. */
    @Test
    void should_send_nothing_new_while_the_traffic_is_held() throws Exception {
        try (FakeService service = new FakeService(answer(422, """
                { "code": "INSUFFICIENT_FUNDS", "message": "x", "timestamp": "2026-12-25T03:00:00Z" }"""))) {
            DrillTraffic refused = new DrillTraffic(service::address, journal, 1);
            refused.resume();
            await("traffic").atMost(LIMIT).until(() -> journal.exchanges().size() > 16);

            refused.hold(true);
            int most = journal.exchanges().size() + 8;
            assertThatThrownBy(() -> await("one more request").atMost(Duration.ofSeconds(1))
                    .until(() -> journal.exchanges().size() > most)).isInstanceOf(ConditionTimeoutException.class);

            refused.hold(false);
            await("traffic after the hold").atMost(LIMIT).until(() -> journal.exchanges().size() > most);
            refused.pause();
        }
    }

    /** Each of the eight has written one request, and then its error. */
    private void startClientsThatFail(String reason) {
        int before = journal.exchanges().size();
        error = reason;
        traffic.resume();
        await("the end of the clients").atMost(LIMIT).until(() -> journal.exchanges().stream()
                .filter(exchange -> exchange.reply().isPresent()).count() == before + 8);
    }
}
