package dev.miniexchange.proof.drill;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.stream.Stream;
import org.springframework.jdbc.core.JdbcTemplate;

/** What PostgreSQL says about itself in drill P1. It must be made before the kill. */
final class PostgresProofs {

    private final DrillRound round;
    private final JdbcTemplate jdbc;
    private final OffsetDateTime startBeforeTheKill;

    PostgresProofs(DrillRound round, JdbcTemplate jdbc) {
        this.round = round;
        this.jdbc = jdbc;
        startBeforeTheKill = findStart();
    }

    /** Rule 12. Without these settings, a kill of PostgreSQL would prove nothing. */
    void proveCommitsAreDurable() {
        List<String> settings = Stream.of("fsync", "synchronous_commit", "full_page_writes")
                .map(name -> name + " " + jdbc.queryForObject("SHOW " + name, String.class)).toList();
        round.prove(settings.equals(List.of("fsync on", "synchronous_commit on", "full_page_writes on")),
                "settings of PostgreSQL: " + settings);
    }

    /** Otherwise the kill has hit something else. Both times are from the clock of the container. */
    void proveItHasStartedAgain() {
        OffsetDateTime start = findStart();
        round.prove(start.isAfter(startBeforeTheKill),
                "PostgreSQL runs since %s, before the kill since %s".formatted(start, startBeforeTheKill));
    }

    private OffsetDateTime findStart() {
        return jdbc.queryForObject("SELECT pg_postmaster_start_time()", OffsetDateTime.class);
    }
}
