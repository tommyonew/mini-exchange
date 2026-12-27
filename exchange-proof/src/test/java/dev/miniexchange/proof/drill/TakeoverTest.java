package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class TakeoverTest {

    private static final Map<Integer, String> OWNERS =
            Map.of(0, "exchange-2-0", 1, "exchange-2-1", 2, "exchange-2-2", 3, "exchange-2-3");

    /**
     * The numbers say nothing. In partition 0, the first engine had an error before the pause. In partition 1, the
     * pause came before the first claim was stored.
     */
    private static final Map<Integer, Long> EPOCHS = Map.of(0, 3L, 1, 1L, 2, 2L, 3, 2L);

    @Test
    void should_have_everything_when_the_second_service_took_each_partition_last() {
        Takeover takeover = new Takeover(EPOCHS, EPOCHS, OWNERS, Map.of(2, 40L));

        assertThat(takeover.hasNewestEpochs()).isTrue();
        assertThat(takeover.hasPartitions()).isTrue();
        assertThat(takeover.hasWork()).isTrue();
    }

    @Test
    void should_not_have_the_newest_epochs_when_another_engine_took_a_partition_later() {
        assertThat(new Takeover(Map.of(0, 3L, 1, 2L, 2, 2L, 3, 2L), EPOCHS, OWNERS, Map.of()).hasNewestEpochs())
                .isFalse();
    }

    @Test
    void should_not_have_the_newest_epochs_when_a_partition_has_no_engine_yet() {
        assertThat(new Takeover(EPOCHS, Map.of(0, 3L, 1, 1L, 2, 2L), OWNERS, Map.of()).hasNewestEpochs()).isFalse();
    }

    @Test
    void should_not_have_the_partitions_when_one_belongs_to_the_first_service() {
        Map<Integer, String> owners =
                Map.of(0, "exchange-2-0", 1, "exchange-1-1", 2, "exchange-2-2", 3, "exchange-2-3");

        assertThat(new Takeover(EPOCHS, EPOCHS, owners, Map.of()).hasPartitions()).isFalse();
    }

    /** For example while Kafka gives the partitions to the consumers again. */
    @Test
    void should_not_have_the_partitions_when_one_belongs_to_nobody() {
        Map<Integer, String> owners = Map.of(0, "exchange-2-0", 1, "exchange-2-1", 2, "exchange-2-2");

        assertThat(new Takeover(EPOCHS, EPOCHS, owners, Map.of()).hasPartitions()).isFalse();
    }

    @Test
    void should_have_no_work_when_no_command_waits_in_kafka() {
        assertThat(new Takeover(EPOCHS, EPOCHS, OWNERS, Map.of()).hasWork()).isFalse();
    }
}
