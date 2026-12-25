package dev.miniexchange.domain.exception;

public class OrderAlreadyFilledException extends ExchangeException {

    public OrderAlreadyFilledException(String message) {
        super(ErrorCode.ORDER_ALREADY_FILLED, message);
    }
}
