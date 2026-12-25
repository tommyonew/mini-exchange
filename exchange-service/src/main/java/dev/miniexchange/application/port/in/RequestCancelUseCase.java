package dev.miniexchange.application.port.in;

public interface RequestCancelUseCase {

    CancelOutcome execute(long orderId);
}
