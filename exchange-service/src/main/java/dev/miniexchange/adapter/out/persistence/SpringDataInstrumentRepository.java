package dev.miniexchange.adapter.out.persistence;

import java.util.Optional;
import org.springframework.data.repository.Repository;

/** A plain Repository has no method that writes. */
interface SpringDataInstrumentRepository extends Repository<InstrumentEntity, String> {

    Optional<InstrumentEntity> findById(String symbol);
}
