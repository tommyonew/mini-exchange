package dev.miniexchange.application.service;

import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import org.springframework.stereotype.Service;

@Service
public class RequestCancelService implements RequestCancelUseCase {

    @Override
    public CancelOutcome execute(long orderId) {
        return CancelOutcome.STORED;
    }
}
