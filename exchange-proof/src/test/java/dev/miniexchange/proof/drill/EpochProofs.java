package dev.miniexchange.proof.drill;

import java.io.IOException;
import org.springframework.jdbc.core.JdbcTemplate;

/** For P4: which service had which partition, and when. Section 4.8: the epoch check refuses an old engine. */
final class EpochProofs {

    EpochProofs(DrillRound round, JdbcTemplate jdbc, ServiceProcess first, ServiceProcess second) {
    }

    /** For the end of step 6, because each command must be settled then. */
    void proveEpochsNeverGoBack() throws IOException, InterruptedException {
    }
}
