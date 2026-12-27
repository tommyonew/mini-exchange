package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The settings of the command line, for example -Ddrill.mode=full. This test can run with some of them itself. */
class DrillModeTest {

    private final Map<String, String> before = new HashMap<>();

    @BeforeEach
    void removeSettings() {
        List.of("drill.mode", "drill.rounds").forEach(name -> before.put(name, System.clearProperty(name)));
    }

    @AfterEach
    void restoreSettings() {
        before.forEach((name, value) -> {
            System.clearProperty(name);
            if (value != null) {
                System.setProperty(name, value);
            }
        });
    }

    @Test
    void should_play_the_quick_rounds_when_no_mode_is_given() {
        assertThat(DrillMode.isFull()).isFalse();
        assertThat(DrillMode.seeds(3, 5)).containsExactly(1L, 2L, 3L);
    }

    @Test
    void should_play_the_quick_rounds_when_the_mode_is_quick() {
        System.setProperty("drill.mode", "quick");

        assertThat(DrillMode.isFull()).isFalse();
        assertThat(DrillMode.seeds(3, 5)).containsExactly(1L, 2L, 3L);
    }

    @Test
    void should_play_all_rounds_when_the_mode_is_full() {
        System.setProperty("drill.mode", "full");

        assertThat(DrillMode.isFull()).isTrue();
        assertThat(DrillMode.seeds(3, 5)).containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void should_play_the_given_number_of_rounds_when_there_is_one() {
        System.setProperty("drill.rounds", "2");

        assertThat(DrillMode.seeds(3, 5)).containsExactly(1L, 2L);
    }

    /** Otherwise a typing error would play the quick mode, and everybody would take it for the full one. */
    @Test
    void should_refuse_a_mode_that_does_not_exist() {
        System.setProperty("drill.mode", "ful");

        assertThatThrownBy(DrillMode::isFull).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ful");
        assertThatThrownBy(() -> DrillMode.seeds(3, 5)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void should_refuse_a_number_of_rounds_that_is_no_number() {
        System.setProperty("drill.rounds", "many");

        assertThatThrownBy(() -> DrillMode.seeds(3, 5)).isInstanceOf(IllegalArgumentException.class);
    }
}
