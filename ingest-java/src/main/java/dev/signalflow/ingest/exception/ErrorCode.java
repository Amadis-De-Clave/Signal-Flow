package dev.signalflow.ingest.exception;

public enum ErrorCode {
    VALIDATION_ERROR,
    MALFORMED_REQUEST,
    NORMALIZATION_ERROR,
    IDEMPOTENCY_CONFLICT,
    UNAUTHORIZED,
    DATABASE_ERROR,
    INTERNAL_ERROR
}
