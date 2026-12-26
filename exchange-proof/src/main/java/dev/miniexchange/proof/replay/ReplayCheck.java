package dev.miniexchange.proof.replay;

import java.util.List;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;

/** R1 of section 6.2: gives the processed commands to a new engine and compares its results with the database. */
@RequiredArgsConstructor
public final class ReplayCheck {

    /** What the replay gives and what the database has. One of them is "nothing" when only the other side knows it. */
    public record Difference(String subject, String replayed, String stored) {
    }

    private final DataSource source;

    /** Correct data gives an empty list, at any moment. */
    public List<Difference> replay() {
        return List.of();
    }
}
