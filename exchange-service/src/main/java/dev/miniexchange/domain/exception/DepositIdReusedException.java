package dev.miniexchange.domain.exception;

public class DepositIdReusedException extends ExchangeException {

    public DepositIdReusedException(String message) {
        super(ErrorCode.DEPOSIT_ID_REUSED, message);
    }
}
