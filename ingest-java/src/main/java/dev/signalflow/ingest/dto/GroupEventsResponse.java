package dev.signalflow.ingest.dto;

import java.time.Instant;
import java.util.List;

public record GroupEventsResponse(
        String fingerprint,
        String service,
        String env,
        Instant from,
        Instant until,
        List<Event> events,
        Cursor nextCursor
) {
    public record Event(long id, Instant timestamp, String severity, String message,
                        String traceId, String requestId) {}

    public record Cursor(Instant timestamp, long id) {}
}
