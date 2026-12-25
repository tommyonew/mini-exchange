package dev.miniexchange.domain.matching;

import static dev.miniexchange.domain.matching.EngineCommands.buy;
import static dev.miniexchange.domain.matching.EngineCommands.cancel;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class CommandFilterTest {

    private static final OrderCommand PLACE_11 = buy(11, 9_000, 100);
    private static final OrderCommand PLACE_12 = buy(12, 9_000, 100);
    private static final OrderCommand PLACE_13 = buy(13, 9_000, 100);

    @Nested
    class Duplicates {

        @Test
        void should_skip_when_id_was_processed() {
            FilteredBatch batch = CommandFilter.select(
                    List.of(PLACE_12, PLACE_11, cancel(11)), Set.of("PLACE:11", "CANCEL:11"));

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_12), 2, 0));
        }

        @Test
        void should_skip_second_copy_in_same_batch() {
            FilteredBatch batch = CommandFilter.select(
                    List.of(PLACE_12, cancel(11), PLACE_12, cancel(11)), Set.of("PLACE:11"));

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_12, cancel(11)), 2, 0));
        }

        @Test
        void should_count_a_duplicate_when_the_place_is_unknown_too() {
            FilteredBatch batch = CommandFilter.select(List.of(cancel(11)), Set.of("CANCEL:11"));

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(), 1, 0));
        }
    }

    @Nested
    class Cancels {

        @Test
        void should_skip_cancel_when_place_was_not_processed() {
            FilteredBatch batch = CommandFilter.select(List.of(PLACE_13, cancel(11)), Set.of("PLACE:12"));

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_13), 0, 1));
        }

        @Test
        void should_skip_cancel_when_place_is_later_in_batch() {
            FilteredBatch batch = CommandFilter.select(List.of(cancel(11), PLACE_11), Set.of());

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_11), 0, 1));
        }

        @Test
        void should_accept_cancel_when_place_is_earlier_in_batch() {
            FilteredBatch batch = CommandFilter.select(List.of(PLACE_11, cancel(11)), Set.of());

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_11, cancel(11)), 0, 0));
        }

        @Test
        void should_accept_cancel_when_place_was_processed() {
            FilteredBatch batch = CommandFilter.select(List.of(cancel(11)), Set.of("PLACE:11"));

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(cancel(11)), 0, 0));
        }

        @Test
        void should_accept_second_copy_of_cancel_when_the_first_was_too_early() {
            FilteredBatch batch = CommandFilter.select(
                    List.of(cancel(11), cancel(11), PLACE_11, cancel(11), cancel(11)), Set.of());

            assertThat(batch).isEqualTo(new FilteredBatch(List.of(PLACE_11, cancel(11)), 1, 2));
        }
    }

    @Test
    void should_count_each_kind_of_skip() {
        FilteredBatch batch = CommandFilter.select(
                List.of(PLACE_11, PLACE_12, cancel(13), PLACE_12, cancel(14), PLACE_13, cancel(11)),
                Set.of("PLACE:11", "CANCEL:11"));

        assertThat(batch.duplicates()).isEqualTo(3);
        assertThat(batch.tooEarly()).isEqualTo(2);
    }

    @Test
    void should_keep_the_order_of_the_commands() {
        FilteredBatch batch = CommandFilter.select(
                List.of(PLACE_13, cancel(12), PLACE_11, cancel(13), PLACE_13, cancel(11)), Set.of("PLACE:12"));

        assertThat(batch.accepted()).containsExactly(PLACE_13, cancel(12), PLACE_11, cancel(13), cancel(11));
    }
}
