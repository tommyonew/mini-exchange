package dev.miniexchange.domain.exception;

/**
 * An expected error. There is one subclass for each code, except VALIDATION_FAILED, REQUEST_NOT_ALLOWED and
 * INTERNAL_ERROR.
 */
public abstract class ExchangeException extends RuntimeException {

    private final ErrorCode code;

    protected ExchangeException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public ErrorCode code() {
        return code;
    }
}
