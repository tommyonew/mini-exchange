package dev.miniexchange.domain.exception;

public class InsufficientFundsException extends ExchangeException {

    public InsufficientFundsException(String message) {
        super(ErrorCode.INSUFFICIENT_FUNDS, message);
    }
}
