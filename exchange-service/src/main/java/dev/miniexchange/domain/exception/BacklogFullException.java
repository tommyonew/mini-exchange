package dev.miniexchange.domain.exception;

public class BacklogFullException extends ExchangeException {

    public BacklogFullException(String message) {
        super(ErrorCode.BACKLOG_FULL, message);
    }
}
