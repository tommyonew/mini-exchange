package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.ErrorResponse;
import dev.miniexchange.domain.exception.ErrorCode;
import dev.miniexchange.domain.exception.ExchangeException;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Turns an error into the reply of section 5.1. */
@RestControllerAdvice
@RequiredArgsConstructor
public class GlobalExceptionHandler {

    private static final String ONE_SECOND = "1";

    private final Clock clock;

    /** The service threw it inside its transaction, so nothing is stored. */
    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuse(ExchangeException error) {
        return switch (error.code()) {
            case SYMBOL_NOT_FOUND, ACCOUNT_NOT_FOUND, ORDER_NOT_FOUND -> reply(HttpStatus.NOT_FOUND, error);
            case ORDER_ALREADY_FILLED, CLIENT_ORDER_ID_REUSED, DEPOSIT_ID_REUSED -> reply(HttpStatus.CONFLICT, error);
            case INSUFFICIENT_FUNDS -> reply(HttpStatus.UNPROCESSABLE_ENTITY, error);
            case BACKLOG_FULL -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.RETRY_AFTER, ONE_SECOND)
                    .body(body(error.code(), error.getMessage()));
            case VALIDATION_FAILED, PARTITION_FENCED, INTERNAL_ERROR -> throw error;
        };
    }

    private ResponseEntity<ErrorResponse> reply(HttpStatus status, ExchangeException error) {
        return ResponseEntity.status(status).body(body(error.code(), error.getMessage()));
    }

    /** The time has microseconds, as every other time of the service. */
    private ErrorResponse body(ErrorCode code, String message) {
        return new ErrorResponse(code.name(), message, clock.instant().truncatedTo(ChronoUnit.MICROS));
    }
}
