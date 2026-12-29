package dev.miniexchange.adapter.in.web;

import com.fasterxml.jackson.databind.JsonMappingException;
import dev.miniexchange.api.ErrorResponse;
import dev.miniexchange.domain.exception.ErrorCode;
import dev.miniexchange.domain.exception.ExchangeException;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * Turns an error into the reply of section 5.1. A 4xx says that nothing is stored. So it is only for the errors of the
 * exchange, and for the five that Spring throws while it reads a request, before the controller runs. All others are a
 * 500, also when they look like a wrong request.
 *
 * <p>It works only for the controllers of this package. A request that fits no endpoint reaches none of them, so it
 * keeps the reply of Spring.
 *
 * <p>Each reply names its format. Otherwise Spring would look for a format that the client likes more, such as YAML.
 */
@Slf4j
@RestControllerAdvice(basePackageClasses = GlobalExceptionHandler.class)
@RequiredArgsConstructor
public class GlobalExceptionHandler {

    private static final String ONE_SECOND = "1";

    private final Clock clock;

    /** The use case threw it inside its transaction, so nothing is stored. No endpoint expects the last four codes. */
    @ExceptionHandler
    public ResponseEntity<ErrorResponse> refuse(ExchangeException error, HttpServletRequest request) {
        return switch (error.code()) {
            case SYMBOL_NOT_FOUND, ACCOUNT_NOT_FOUND, ORDER_NOT_FOUND -> refuse(HttpStatus.NOT_FOUND, error);
            case ORDER_ALREADY_FILLED, CLIENT_ORDER_ID_REUSED, DEPOSIT_ID_REUSED -> refuse(HttpStatus.CONFLICT, error);
            case INSUFFICIENT_FUNDS -> refuse(HttpStatus.UNPROCESSABLE_ENTITY, error);
            case BACKLOG_FULL -> refuse(HttpStatus.SERVICE_UNAVAILABLE, error);
            case VALIDATION_FAILED, PARTITION_FENCED, REQUEST_NOT_ALLOWED, INTERNAL_ERROR ->
                    reportUnexpected(error, request);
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

    /** Nobody knows if something is stored, for example after a broken connection. Only the log says why. */
    @ExceptionHandler
    public ResponseEntity<ErrorResponse> reportUnexpected(Exception error, HttpServletRequest request) {
        log.error("{} {} failed with an unexpected error", request.getMethod(), request.getRequestURI(), error);
        return ResponseEntity.internalServerError().contentType(MediaType.APPLICATION_JSON)
                .body(body(ErrorCode.INTERNAL_ERROR, "The result is unknown. Send the same request again"));
    }

    private ResponseEntity<ErrorResponse> refuse(HttpStatus status, ExchangeException error) {
        return reply(status, error.code(), error.getMessage());
    }

    /** It names the fields and nothing else, because the messages of Spring and Jackson show class names. */
    private ResponseEntity<ErrorResponse> refuseValues(Stream<String> names) {
        return refuseRequest("Missing or not allowed: " + names.distinct().sorted().collect(Collectors.joining(", ")));
    }

    private ResponseEntity<ErrorResponse> refuseRequest(String message) {
        return reply(HttpStatus.BAD_REQUEST, ErrorCode.VALIDATION_FAILED, message);
    }

    private ResponseEntity<ErrorResponse> reply(HttpStatus status, ErrorCode code, String message) {
        log.info("A request is refused with {} {}: {}", status.value(), code, message);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (code == ErrorCode.BACKLOG_FULL) {
            headers.set(HttpHeaders.RETRY_AFTER, ONE_SECOND);
        }
        return new ResponseEntity<>(body(code, message), headers, status);
    }

    /** The time has microseconds, as every other time of the service. */
    private ErrorResponse body(ErrorCode code, String message) {
        return new ErrorResponse(code.name(), message, clock.instant().truncatedTo(ChronoUnit.MICROS));
    }
}
