package dev.miniexchange.application.port.in;

public interface GetOrderUseCase {

    OrderView execute(long orderId);
}
