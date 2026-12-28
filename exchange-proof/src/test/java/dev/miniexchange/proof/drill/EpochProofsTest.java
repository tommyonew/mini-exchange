package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.drill.EpochProofs.Settled;
import dev.miniexchange.proof.drill.ServiceLog.Engine;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The times of the engines come from a round of P4 that ran without the epoch check. */
class EpochProofsTest {

    private static final List<Engine> ENGINES = List.of(
            new Engine(0, 2, OffsetDateTime.parse("2026-12-28T03:32:12.388+07:00")),
            new Engine(0, 3, OffsetDateTime.parse("2026-12-28T03:32:23.855+07:00")));

    @Test
    void should_find_nothing_when_each_epoch_ended_at_the_next_one() {
        assertThat(EpochProofs.countLate(List.of(settled(2, "20:32:23.840112"), settled(3, "20:32:23.990001")),
                ENGINES)).isZero();
    }

    /** Two commands of the new epoch are right, and one of the old epoch is late. So the numbers cannot be mixed up. */
    @Test
    void should_find_a_command_of_an_old_epoch_after_one_of_the_new_epoch() {
        assertThat(EpochProofs.countLate(List.of(settled(3, "20:32:23.990001"), settled(3, "20:32:24.003417"),
                settled(2, "20:32:24.010250")), ENGINES)).isEqualTo(1);
    }

    /** The new engine has read its orders already, so its book misses this command. */
    @Test
    void should_find_a_command_of_an_old_epoch_before_the_first_one_of_the_new_epoch() {
        assertThat(EpochProofs.countLate(List.of(settled(2, "20:32:23.873400"), settled(3, "20:32:23.990001"),
                settled(3, "20:32:24.003417")), ENGINES)).isEqualTo(1);
    }

    /** The log cuts the time of the engine to milliseconds, and the database does not. */
    @Test
    void should_find_nothing_when_the_command_was_settled_in_the_same_millisecond() {
        assertThat(EpochProofs.countLate(List.of(settled(2, "20:32:23.855900")), ENGINES)).isZero();
    }

    @Test
    void should_find_no_shared_epoch_when_each_engine_has_its_own() {
        assertThat(EpochProofs.countShared(ENGINES)).isZero();
    }

    /** Then nobody can tell which of the two may settle, and the epoch check refuses none of them. */
    @Test
    void should_find_the_shared_epoch_when_two_engines_have_the_same() {
        Engine second = new Engine(0, 3, OffsetDateTime.parse("2026-12-28T03:32:25.120+07:00"));

        assertThat(EpochProofs.countShared(List.of(ENGINES.get(0), ENGINES.get(1), second))).isEqualTo(1);
    }

    private static Settled settled(long epoch, String time) {
        return new Settled(epoch, Instant.parse("2026-12-27T" + time + "Z"));
    }
}
