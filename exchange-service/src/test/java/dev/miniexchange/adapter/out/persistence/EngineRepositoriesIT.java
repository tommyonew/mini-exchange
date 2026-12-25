package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import dev.miniexchange.application.port.out.EnginePartitionPort;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** The statements of section 4.8 against the real database. */
class EngineRepositoriesIT extends IntegrationTest {

    @Autowired
    private EnginePartitionPort partitions;

    @Nested
    class Partition {

        @BeforeEach
        void giveEachPartitionItsOwnNumbers() {
            jdbc.update("UPDATE engine_partition SET epoch = 5 + partition_id, last_seq = 40 + partition_id");
        }

        @Test
        void should_raise_epoch_when_claimed() {
            assertThat(partitions.claim(1)).isEqualTo(7);
            assertThat(partitions.claim(1)).isEqualTo(8);

            assertThat(rows("engine_partition", "partition_id")).extracting("epoch", "last_seq")
                    .containsExactly(tuple(5L, 40L), tuple(8L, 41L), tuple(7L, 42L), tuple(8L, 43L));
        }

        @Test
        void should_find_last_sequence_when_epoch_is_current() {
            assertThat(partitions.lock(1, 6)).hasValue(41);
        }

        /** Partition 0 has the epoch 5, so the partition counts too. */
        @Test
        void should_find_nothing_when_epoch_is_old() {
            assertThat(partitions.lock(1, 5)).isEmpty();
        }

        @Test
        void should_change_only_its_partition_when_sequence_advances() {
            partitions.advanceSequence(1, 90);

            assertThat(rows("engine_partition", "partition_id")).extracting("epoch", "last_seq")
                    .containsExactly(tuple(5L, 40L), tuple(6L, 90L), tuple(7L, 42L), tuple(8L, 43L));
        }
    }

    private List<Map<String, Object>> rows(String table, String order) {
        return jdbc.queryForList("SELECT * FROM " + table + " ORDER BY " + order);
    }
}
