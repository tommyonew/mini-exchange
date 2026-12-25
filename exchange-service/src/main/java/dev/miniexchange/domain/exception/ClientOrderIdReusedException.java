package dev.miniexchange.domain.exception;

public class ClientOrderIdReusedException extends ExchangeException {

    public ClientOrderIdReusedException(String message) {
        super(ErrorCode.CLIENT_ORDER_ID_REUSED, message);
    }
}
