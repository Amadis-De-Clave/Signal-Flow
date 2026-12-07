package dev.signalflow.ingest.service;

import dev.signalflow.ingest.dto.LogRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class RequestHashTest {
    @Test
    void distinguishesNullEmptyAndFieldBoundaries() {
        Instant time = Instant.parse("2023-01-01T00:00:00Z");
        LogRequest first = new LogRequest(time, "a", "bc", "ERROR", "message", null, null);
        LogRequest second = new LogRequest(time, "ab", "c", "ERROR", "message", null, null);
        LogRequest third = new LogRequest(time, "a", "bc", "ERROR", "message", "", null);
        assertThat(RequestHash.of(first)).isEqualTo(
                "3b3b2e6ebd2c1931993074ef9efa53df47b1566d314d4b4d9949fe3f9a222b38");
        assertThat(RequestHash.of(first)).isNotEqualTo(RequestHash.of(second));
        assertThat(RequestHash.of(first)).isNotEqualTo(RequestHash.of(third));
    }
}
