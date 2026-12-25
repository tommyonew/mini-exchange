package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.LoadInstrumentPort;
import java.util.OptionalInt;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class InstrumentJpaRepository implements LoadInstrumentPort {

    private final SpringDataInstrumentRepository instruments;
    private final InstrumentPersistenceMapper mapper;

    @Override
    public OptionalInt findPartition(String symbol) {
        return instruments.findById(symbol).stream().mapToInt(mapper::toPartition).findFirst();
    }
}
