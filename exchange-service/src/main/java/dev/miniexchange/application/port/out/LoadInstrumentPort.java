package dev.miniexchange.application.port.out;

import java.util.OptionalInt;

public interface LoadInstrumentPort {

    /** Returns nothing when the symbol is unknown. */
    OptionalInt findPartition(String symbol);
}
