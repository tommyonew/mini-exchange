package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.proof.drill.CrashAspect.Point;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Whether Kafka goes on with the batch that died. The crash line of K6 names the whole batch, and those of K4 and K5
 * name only the commands that it has settled. The sweeper sends a command again when it waits for too long. So Kafka
 * can have it twice, and the second copy can be in this batch.
 */
class CrashProofsTest {

    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_go_on_with_the_batch_when_all_older_ones_are_acknowledged(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"), List.of("PLACE:1", "PLACE:2"),
                List.of("PLACE:3", "PLACE:4", "PLACE:5"))).isTrue();
    }

    /** An older batch has settled the orders 1 and 2, and their first copies are acknowledged. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5"})
    void should_go_on_with_the_batch_when_it_has_second_copies_of_settled_commands(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"), List.of("PLACE:1", "PLACE:2"),
                List.of("PLACE:1", "PLACE:3", "PLACE:2", "PLACE:4", "PLACE:5"))).isTrue();
    }

    @Test
    void should_go_on_with_the_batch_when_the_crash_line_names_second_copies_too() {
        assertThat(CrashProofs.comesNext(Point.K6, List.of("PLACE:1", "PLACE:3", "PLACE:2"),
                List.of("PLACE:1", "PLACE:2"), List.of("PLACE:1", "PLACE:3", "PLACE:2", "PLACE:4"))).isTrue();
    }

    @ParameterizedTest
    @EnumSource(names = {"K4", "K5"})
    void should_go_on_with_the_batch_when_both_copies_are_in_it(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"), List.of("PLACE:1", "PLACE:2"),
                List.of("PLACE:3", "PLACE:3", "PLACE:4", "PLACE:5"))).isTrue();
    }

    @Test
    void should_go_on_with_the_batch_when_the_crash_line_names_both_copies() {
        assertThat(CrashProofs.comesNext(Point.K6, List.of("PLACE:3", "PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2"), List.of("PLACE:3", "PLACE:3", "PLACE:4", "PLACE:5"))).isTrue();
    }

    /** Rule 3 is broken: a command was acknowledged before the commit of its batch. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_find_that_a_part_is_missing_when_it_was_acknowledged_too_early(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3"), List.of("PLACE:4", "PLACE:5"))).isFalse();
    }

    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_find_that_the_batch_is_missing_when_nothing_waits(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3", "PLACE:4"), List.of())).isFalse();
    }

    /** Rule 3 is broken again, but the sweeper has sent both orders twice. The second copies wait, not the batch. */
    @Test
    void should_find_that_the_batch_is_missing_when_only_its_second_copies_wait() {
        assertThat(CrashProofs.comesNext(Point.K6, List.of("PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3", "PLACE:4"), List.of("PLACE:3", "PLACE:4", "PLACE:5")))
                .isFalse();
    }

    /** Order 3 was acknowledged too early. Its second copy waits, but it comes after order 4 and not before it. */
    @Test
    void should_find_that_a_part_is_missing_when_only_its_second_copy_waits() {
        assertThat(CrashProofs.comesNext(Point.K6, List.of("PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3"), List.of("PLACE:4", "PLACE:3", "PLACE:5"))).isFalse();
    }

    /** A crash line without commands proves nothing. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_find_no_batch_when_the_crash_line_names_no_command(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of(), List.of("PLACE:1"), List.of("PLACE:2"))).isFalse();
    }

    /** Order 2 has only one copy. So it is not a second copy, but a batch that was never acknowledged. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5", "K6"})
    void should_find_an_older_batch_when_it_was_never_acknowledged(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"), List.of("PLACE:1"),
                List.of("PLACE:2", "PLACE:3", "PLACE:4", "PLACE:5"))).isFalse();
    }

    /** The batch has just settled order 3. So its first copy was acknowledged and had no effect. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5"})
    void should_find_a_command_without_effect_when_only_its_first_copy_was_acknowledged(Point point) {
        assertThat(CrashProofs.comesNext(point, List.of("PLACE:3", "PLACE:4"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3"), List.of("PLACE:3", "PLACE:4", "PLACE:5"))).isFalse();
    }

    @Test
    void should_name_a_command_once_when_both_copies_are_in_the_batch() {
        assertThat(CrashProofs.toList("partition 0 after [PLACE:3, PLACE:4, PLACE:3]"))
                .containsExactly("PLACE:3", "PLACE:4");
    }

    @Test
    void should_name_each_message_when_both_copies_are_in_the_batch() {
        assertThat(CrashProofs.toMessages("partition 0 after [PLACE:3, PLACE:4, PLACE:3]"))
                .containsExactly("PLACE:3", "PLACE:4", "PLACE:3");
    }

    /** The report shows this list next to the commands of the crash line. */
    @ParameterizedTest
    @EnumSource(names = {"K4", "K5"})
    void should_leave_out_second_copies_when_the_crash_line_does_not_name_them(Point point) {
        assertThat(CrashProofs.findNext(point, 2, List.of("PLACE:1", "PLACE:2"),
                List.of("PLACE:1", "PLACE:2", "PLACE:3", "PLACE:3", "PLACE:4", "PLACE:5")))
                .containsExactly("PLACE:3", "PLACE:4");
    }

    @Test
    void should_keep_second_copies_when_the_crash_line_names_them() {
        assertThat(CrashProofs.findNext(Point.K6, 4, List.of("PLACE:1", "PLACE:2"),
                List.of("PLACE:1", "PLACE:3", "PLACE:3", "PLACE:4", "PLACE:5")))
                .containsExactly("PLACE:1", "PLACE:3", "PLACE:3", "PLACE:4");
    }
}
