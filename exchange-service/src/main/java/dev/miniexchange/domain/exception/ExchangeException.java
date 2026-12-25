package dev.miniexchange.domain.exception;

/** An expected error. There is one subclass for each code, except VALIDATION_FAILED and INTERNAL_ERROR. */
public abstract class ExchangeException extends RuntimeException {

    protected ExchangeException(ErrorCode code, String message) {
    }

    public ErrorCode code() {
        return null;
    }
}
