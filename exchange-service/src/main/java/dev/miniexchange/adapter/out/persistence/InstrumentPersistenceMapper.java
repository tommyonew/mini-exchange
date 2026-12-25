package dev.miniexchange.adapter.out.persistence;

import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants.ComponentModel;

/** The port asks only for the partition, so the mapping is one value and is written by hand. */
@Mapper(componentModel = ComponentModel.SPRING)
interface InstrumentPersistenceMapper {

    default int toPartition(InstrumentEntity instrument) {
        return instrument.getPartitionId();
    }
}
