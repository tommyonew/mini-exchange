package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.BalanceResponse;
import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.DepositResponse;
import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.OrderView;
import dev.miniexchange.application.port.in.PlaceOrderCommand;
import dev.miniexchange.domain.ledger.Deposit;
import dev.miniexchange.domain.order.OrderTerms;
import java.util.List;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants.ComponentModel;

@Mapper(componentModel = ComponentModel.SPRING)
interface ExchangeWebMapper {

    @Mapping(target = "terms", source = "request")
    PlaceOrderCommand toCommand(PlaceOrderRequest request);

    OrderTerms toTerms(PlaceOrderRequest request);

    @Mapping(target = ".", source = "terms")
    OrderResponse toResponse(OrderView order);

    Deposit toDeposit(DepositRequest request);

    DepositResponse toResponse(Deposit deposit);

    List<BalanceResponse> toResponses(List<BalanceView> balances);
}
