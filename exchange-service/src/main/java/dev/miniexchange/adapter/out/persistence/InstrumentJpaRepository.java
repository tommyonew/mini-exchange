package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.out.LoadInstrumentPort;
import java.util.OptionalInt;
import org.springframework.stereotype.Repository;

@Repository
public class InstrumentJpaRepository implements LoadInstrumentPort {

    @Override
    public OptionalInt findPartition(String symbol) {
        return OptionalInt.empty();
    }
}
