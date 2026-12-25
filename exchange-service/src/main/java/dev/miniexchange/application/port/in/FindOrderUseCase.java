package dev.miniexchange.application.port.in;

public interface FindOrderUseCase {

    OrderView execute(long accountId, String clientOrderId);
}
