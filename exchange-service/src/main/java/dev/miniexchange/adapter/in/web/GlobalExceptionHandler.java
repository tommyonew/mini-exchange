package dev.miniexchange.adapter.in.web;

import com.fasterxml.jackson.databind.JsonMappingException;
import dev.miniexchange.api.ErrorResponse;
import dev.miniexchange.domain.exception.ErrorCode;
import dev.miniexchange.domain.exception.ExchangeException;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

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

    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuseBody(HttpMessageNotReadableException error) {
        if (error.getCause() instanceof JsonMappingException wrongType && !wrongType.getPath().isEmpty()) {
            return refuseValues(Stream.of(wrongType.getPath().get(0).getFieldName()));
        }
        return refuseRequest("The body is missing or is not a valid JSON object");
    }

    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuseFields(MethodArgumentNotValidException error) {
        return refuseValues(error.getFieldErrors().stream().map(FieldError::getField));
    }

    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuseParameters(HandlerMethodValidationException error) {
        return refuseValues(error.getParameterValidationResults().stream()
                .map(result -> result.getMethodParameter().getParameterName()));
    }

    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuseParameter(MethodArgumentTypeMismatchException error) {
        return refuseValues(Stream.of(error.getName()));
    }

    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuseParameter(MissingServletRequestParameterException error) {
        return refuseValues(Stream.of(error.getParameterName()));
    }

    /** It names the fields and nothing else, because the messages of Spring and Jackson show class names. */
    private ResponseEntity<ErrorResponse> refuseValues(Stream<String> names) {
        return refuseRequest("Missing or not allowed: " + names.distinct().sorted().collect(Collectors.joining(", ")));
    }

    private ResponseEntity<ErrorResponse> refuseRequest(String message) {
        return ResponseEntity.badRequest().body(body(ErrorCode.VALIDATION_FAILED, message));
    }

    private ResponseEntity<ErrorResponse> reply(HttpStatus status, ExchangeException error) {
        return ResponseEntity.status(status).body(body(error.code(), error.getMessage()));
    }

    /** The time has microseconds, as every other time of the service. */
    private ErrorResponse body(ErrorCode code, String message) {
        return new ErrorResponse(code.name(), message, clock.instant().truncatedTo(ChronoUnit.MICROS));
    }
}
