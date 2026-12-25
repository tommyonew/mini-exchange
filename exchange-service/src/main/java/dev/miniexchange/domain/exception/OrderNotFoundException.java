package dev.miniexchange.domain.exception;

public class OrderNotFoundException extends ExchangeException {

    public OrderNotFoundException(String message) {
        super(ErrorCode.ORDER_NOT_FOUND, message);
    }
}
