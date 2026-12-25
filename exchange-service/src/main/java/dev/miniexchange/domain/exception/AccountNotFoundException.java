package dev.miniexchange.domain.exception;

public class AccountNotFoundException extends ExchangeException {

    public AccountNotFoundException(String message) {
        super(ErrorCode.ACCOUNT_NOT_FOUND, message);
    }
}
