package dev.miniexchange.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.application.port.out.LoadInstrumentPort;
import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;

class InstrumentIT extends IntegrationTest {

    @Autowired
    private LoadInstrumentPort instruments;

    @ParameterizedTest
    @CsvSource({"ALFA, 0", "DELT, 1", "KAPA, 3"})
    void should_find_the_partition_when_symbol_is_known(String symbol, int partitionId) {
        assertThat(instruments.findPartition(symbol)).hasValue(partitionId);
    }
}
