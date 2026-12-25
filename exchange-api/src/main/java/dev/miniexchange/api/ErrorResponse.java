package dev.miniexchange.api;

import java.time.Instant;

/** The body of every error. */
public record ErrorResponse(String code, String message, Instant timestamp) {
}
