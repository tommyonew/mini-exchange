package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.domain.order.OrderTerms;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants.ComponentModel;

@Mapper(componentModel = ComponentModel.SPRING)
interface OrderPersistenceMapper {

    @Mapping(target = "orderId", source = "id")
    @Mapping(target = "terms", source = "order")
    OrderView toView(OrderEntity order);

    OrderTerms toTerms(OrderEntity order);
}
