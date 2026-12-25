package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.BalanceView;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants.ComponentModel;

@Mapper(componentModel = ComponentModel.SPRING)
interface BalancePersistenceMapper {

    BalanceView toView(BalanceEntity balance);
}
