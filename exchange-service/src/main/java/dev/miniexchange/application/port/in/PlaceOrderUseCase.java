package dev.miniexchange.application.port.in;

public interface PlaceOrderUseCase {

    PlaceOrderResult execute(PlaceOrderCommand command);
}
