package dev.miniexchange.proof.drill;

import static dev.miniexchange.proof.drill.DrillRoundDrill.ENGINE_OFF;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a round reports when it cannot go on to its end. It is always red, and it checks what it still can. */
@Timeout(300)
class EarlyEndDrill extends DrillSetup {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    EarlyEndDrill() {
        super(DrillRoundDrill.REPORTS);
    }

    @Test
    void should_be_red_and_say_why_when_the_round_ends_in_step_1() throws Exception {
        try (ServerSocket other = new ServerSocket(8080, 1, InetAddress.getByName("127.0.0.1"))) {
            assertThatThrownBy(() -> play("blocked", 8, none -> { })).isInstanceOf(IllegalStateException.class);
        }

        assertThat(lastReport("blocked")).startsWith("RED  blocked, seed 8, ended early: ")
                .contains("A service runs already on port 8080", "left out: all checks, no service was started");
    }

    /** No check has found anything here. So only the missing checks can make the round red. */
    @Test
    void should_be_red_and_say_why_when_the_round_ends_before_the_checks() throws Exception {
        assertThatThrownBy(() -> play("early", 9, round -> {
            round.startService("--spring.datasource.url=jdbc:postgresql://127.0.0.1:1/none");
            round.continueTraffic();
        })).isInstanceOf(IllegalStateException.class);

        assertThat(lastReport("early")).startsWith("RED  early, seed 9, ended early: ")
                .contains("The service is not ready: exit code 1").doesNotContain(System.lineSeparator() + "RED")
                .contains("left out: audit, ", "left out: journal, ", "left out: replay, ", "does not exist");
    }

    /** A drill that waits in vain ends like this. The engine is off, so no command takes effect. */
    @Test
    void should_still_check_what_it_can_when_the_round_ends_early() throws Exception {
        assertThatThrownBy(() -> play("cut", 13, round -> {
            round.startService(ENGINE_OFF);
            round.startTraffic();
            await("orders").atMost(LIMIT).until(() -> count("SELECT count(*) FROM orders") >= 100);
            jdbc.update("UPDATE balance SET available = available + 1 WHERE account_id = 7 AND asset = 'IDR'");
            throw new IllegalStateException("planted");
        })).hasMessage("planted");

        assertThat(lastReport("cut")).startsWith("RED  cut, seed 13, ended early: ")
                .contains("RED  audit: [AuditFinding[queryId=I2, detail=7 IDR]]", "ok   journal: []", "ok   replay: []")
                .containsPattern("left out: C4 and C5, [1-9]\\d* commands are pending");
    }

    /** All checks were green, and then the round fails. An Error of Java is the hardest case, it is no Exception. */
    @Test
    void should_be_red_and_say_why_when_the_round_ends_after_green_checks() throws Exception {
        assertThatThrownBy(() -> play("late", 10, round -> {
            round.startService();
            round.startTraffic();
            round.awaitEnoughTraffic();
            round.check();
            assertThat(round.problems()).isEmpty();
            throw new NoClassDefFoundError("planted");
        })).isInstanceOf(NoClassDefFoundError.class);

        assertThat(lastReport("late")).startsWith("RED  late, seed 10, ended early: ").contains("planted");
    }

    /** No check expects an order without its fields. Such an error must not hide why the round has ended. */
    @Test
    void should_keep_the_reason_and_the_other_checks_when_a_check_breaks_off() throws Exception {
        assertThatThrownBy(() -> play("broken", 15, round -> {
            round.startService().awaitReady();
            ClientJournal journal = round.journal();
            journal.write(journal.write(new Cancel(null, 1)), new Stored(null));
            throw new IllegalStateException("planted");
        })).hasMessage("planted").satisfies(reason ->
                assertThat(reason.getSuppressed()).singleElement().isInstanceOf(NullPointerException.class));

        assertThat(lastReport("broken")).startsWith("RED  broken, seed 15, ended early: ")
                .contains("planted", "ok   audit: []", "left out: journal, ", "ok   replay: []");
    }

    /** The other rounds of its drill go on. So the summary must name it. */
    @Test
    void should_count_a_round_that_ended_early_as_red() {
        assertThatThrownBy(() -> play("counted", 12, none -> {
            throw new IllegalStateException("planted");
        })).hasMessage("planted");

        assertThat(summary.lines()).contains("counted: rounds 1, red 1, seeds of the red rounds [12]");
    }
}
