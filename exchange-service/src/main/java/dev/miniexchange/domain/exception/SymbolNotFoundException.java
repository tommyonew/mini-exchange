package dev.miniexchange.domain.exception;

public class SymbolNotFoundException extends ExchangeException {

    public SymbolNotFoundException(String message) {
        super(ErrorCode.SYMBOL_NOT_FOUND, message);
    }
}
