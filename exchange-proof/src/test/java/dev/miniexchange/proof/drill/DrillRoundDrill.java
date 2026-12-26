package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a round reports when it goes wrong. An exchange that is empty or dead passes every check of section 6. */
@Timeout(300)
class DrillRoundDrill extends DrillSetup {

    /** Most of these rounds are red on purpose. So they are not among the reports of the drills. */
    DrillRoundDrill() {
        super(Path.of("target", "drill-self-test"));
    }

    @Test
    void should_be_red_when_nothing_happened() throws Exception {
        DrillRound played = play("nothing", 1, round -> {
            round.startService();
            round.continueTraffic();
        });

        assertThat(played.problems()).containsExactlyInAnyOrder("confirmed orders: 0, needed: 100",
                "trades: 0, needed: 50", "cancels that worked: 0, needed: 5");
    }

    /** The clients are faster than the engine. So commands wait at every moment of the traffic. */
    @Test
    void should_be_red_and_keep_the_evidence_when_the_service_stays_dead() throws Exception {
        DrillRound played = play("dead", 2, round -> {
            ServiceProcess service = round.startService();
            round.startTraffic();
            service.diesWithin(Duration.ofSeconds(2));
            service.close();
        });

        assertThat(played.problems()).anyMatch(problem -> problem.matches("pending commands .*: [1-9]\\d*"))
                .anyMatch(problem -> problem.contains("exit code 137"));
        assertThat(played.folder().resolve("report.txt")).content().startsWith("RED")
                .contains("audit: []", "replay: []");
        assertThat(played.folder().resolve("journal.txt")).content().contains("Stored[");
        assertThat(played.folder().resolve("tables.sql")).content().contains("COPY public.orders ");
    }

    /** Only the sweeper can send these commands again. With its normal cut-off of 5 minutes, the round is red. */
    @Test
    void should_drain_when_kafka_has_lost_the_messages() throws Exception {
        DrillRound played = play("lost", 3, round -> {
            ServiceProcess first = round.startService();
            round.startTraffic();
            first.diesWithin(Duration.ofSeconds(2));
            first.close();
            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM outbox x WHERE published_at IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
                    """, Long.class)).as("messages that no engine has processed").isPositive();
            infrastructure.deleteMessages();
            round.startService();
            round.continueTraffic();
        });

        assertThat(played.problems()).isEmpty();
    }

    /** Its book belongs to the old tables. So it would write old orders into the new ones. */
    @Test
    void should_not_clear_the_exchange_while_a_service_runs() throws Exception {
        play("first", 4, round -> {
            round.startService();
            round.continueTraffic();

            assertThatThrownBy(() -> play("second", 5, none -> { })).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("8080");
            assertThat(jdbc.queryForObject("SELECT count(*) FROM instrument", Long.class)).isEqualTo(8);
        });
    }
}
