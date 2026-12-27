package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DrillSummaryTest {

    private final DrillSummary summary = new DrillSummary();

    @Test
    void should_name_the_seeds_of_all_red_rounds() {
        summary.add("R", 1, true);
        summary.add("R", 2, false);
        summary.add("R", 3, true);
        summary.add("R", 4, false);

        assertThat(summary.lines()).containsExactly("R: rounds 4, red 2, seeds of the red rounds [2, 4]");
    }

    @Test
    void should_count_each_drill_on_its_own() {
        summary.add("K1", 1, true);
        summary.add("K2", 1, false);
        summary.add("K1", 2, true);

        assertThat(summary.lines()).containsExactly("K1: rounds 2, red 0, seeds of the red rounds []",
                "K2: rounds 1, red 1, seeds of the red rounds [1]");
    }

    /** The folders of the rounds are next to it. */
    @Test
    void should_write_its_lines_to_a_file(@TempDir Path reports) throws Exception {
        summary.add("R", 7, false);

        summary.write(reports);

        assertThat(Files.list(reports)).singleElement().satisfies(file -> {
            assertThat(file.getFileName().toString()).endsWith("-summary.txt");
            assertThat(file).content().contains("R: rounds 1, red 1, seeds of the red rounds [7]");
        });
    }
}
