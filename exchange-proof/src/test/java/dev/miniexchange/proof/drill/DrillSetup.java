package dev.miniexchange.proof.drill;

import dev.miniexchange.api.DepositRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.springframework.jdbc.core.JdbcTemplate;

/** The containers for the rounds of one class, and the frame of a round. A drill adds its failure and its proofs. */
@Slf4j
@TestInstance(Lifecycle.PER_CLASS)
abstract class DrillSetup {

    /** With this money and these shares, no order of a round is refused. */
    static final List<DepositRequest> MUCH_MORE = OrderGenerator.deposits().stream()
            .map(usual -> new DepositRequest("more-" + usual.depositId(), usual.accountId(), usual.asset(),
                    1_000_000_000_000L)).toList();

    /** What a drill does in its round, between the empty database and the checks. */
    interface Steps {

        void play(DrillRound round) throws Exception;
    }

    final DrillSummary summary = new DrillSummary();
    private final Path reports;
    Infrastructure infrastructure;
    JdbcTemplate jdbc;

    DrillSetup() {
        this(Path.of("target", "drill"));
    }

    DrillSetup(Path reports) {
        this.reports = reports;
    }

    @BeforeAll
    final void startInfrastructure() throws Exception {
        infrastructure = new Infrastructure();
        jdbc = new JdbcTemplate(infrastructure.database());
    }

    /** JUnit also calls this after a start that failed. An error here would hide the reason. */
    @AfterAll
    final void stopInfrastructure() throws Exception {
        if (infrastructure != null) {
            try {
                summary.lines().forEach(log::info);
                summary.write(reports);
            } finally {
                infrastructure.close();
            }
        }
    }

    /** Plays a round from the empty database to the report. Whatever ends it early is also in the report. */
    final DrillRound play(String drill, long seed, Steps steps) throws Exception {
        DrillRound round = new DrillRound(reports, drill, seed, infrastructure);
        try (round) {
            playAll(steps, round);
        } finally {
            summary.add(drill, seed, round.isGreen());
        }
        return round;
    }

    private static void playAll(Steps steps, DrillRound round) throws Exception {
        try {
            round.clear();
            steps.play(round);
            round.check();
        } catch (Throwable reason) {
            // An error in the last checks comes along as suppressed, and does not replace the reason.
            try (AutoCloseable lastChecks = () -> round.endedEarly(reason)) {
                throw reason;
            }
        }
    }

    final long count(String sql) {
        return jdbc.queryForObject(sql, Long.class);
    }

    final String lastReport(String drill) throws IOException {
        try (Stream<Path> rounds = Files.list(reports)) {
            Path last = rounds.filter(round -> round.toString().contains("-" + drill + "-")).sorted()
                    .reduce((earlier, later) -> later).orElseThrow();
            return Files.readString(last.resolve("report.txt"));
        }
    }
}
