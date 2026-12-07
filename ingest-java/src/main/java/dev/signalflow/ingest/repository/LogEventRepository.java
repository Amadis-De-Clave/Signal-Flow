package dev.signalflow.ingest.repository;

import dev.signalflow.ingest.dto.LogRequest;
import dev.signalflow.ingest.dto.GroupEventsResponse;
import dev.signalflow.ingest.dto.IngestResponse;
import dev.signalflow.ingest.dto.TopGroupsResponse;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

@Repository
public class LogEventRepository {

    public record IdempotencyRecord(String requestHash, IngestResponse response) {}

    private final JdbcTemplate jdbc;

    public LogEventRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Returns {@code true} when at least one row with the given fingerprint
     * already exists in the minute-aggregate table (used for dedup hit tracking).
     */
    public boolean fingerprintExists(String fingerprint) {
        Boolean exists = jdbc.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM fingerprint_minute_agg WHERE fingerprint = ?)",
                Boolean.class,
                fingerprint);
        return Boolean.TRUE.equals(exists);
    }

    public boolean reserveIdempotencyKey(String key, String requestHash, IngestResponse response) {
        return jdbc.update("""
                INSERT INTO ingestion_idempotency
                    (idempotency_key, request_hash, fingerprint, normalized_message)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                """, key, requestHash, response.fingerprint(), response.normalizedMessage()) == 1;
    }

    public IdempotencyRecord findIdempotencyKey(String key) {
        return jdbc.queryForObject("""
                SELECT request_hash, fingerprint, normalized_message
                FROM ingestion_idempotency WHERE idempotency_key = ?
                """, (rs, rowNum) -> new IdempotencyRecord(
                rs.getString("request_hash"),
                new IngestResponse(rs.getString("fingerprint"), rs.getString("normalized_message"))), key);
    }

    public void saveLogEvent(LogRequest request, String normalizedMessage, String fingerprint) {
        jdbc.update("""
                INSERT INTO log_events
                    (event_time, service, env, severity, message,
                     normalized_message, fingerprint, trace_id, request_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                Timestamp.from(request.timestamp()),
                request.service(),
                request.env(),
                request.severity().toUpperCase(),
                request.message(),
                normalizedMessage,
                fingerprint,
                request.traceId(),
                request.requestId());
    }

    /**
     * Upserts the per-minute aggregate bucket for the given event.
     * On conflict the count and first/last seen times are updated;
     * the original sample_message is preserved so the group always has
     * a stable representative example.
     */
    public void upsertMinuteAggregate(LogRequest request, String normalizedMessage, String fingerprint) {
        Timestamp ts = Timestamp.from(request.timestamp());
        jdbc.update("""
                INSERT INTO fingerprint_minute_agg
                    (bucket_start, service, env, fingerprint, normalized_message,
                     severity, event_count, first_seen, last_seen, sample_message)
                VALUES (date_trunc('minute', CAST(? AS timestamptz) AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',
                        ?, ?, ?, ?, ?, 1, ?, ?, ?)
                ON CONFLICT (bucket_start, service, env, fingerprint)
                DO UPDATE SET
                    event_count   = fingerprint_minute_agg.event_count + 1,
                    first_seen    = LEAST(fingerprint_minute_agg.first_seen, EXCLUDED.first_seen),
                    last_seen     = GREATEST(fingerprint_minute_agg.last_seen, EXCLUDED.last_seen),
                    sample_message = fingerprint_minute_agg.sample_message
                """,
                ts,
                request.service(),
                request.env(),
                fingerprint,
                normalizedMessage,
                request.severity().toUpperCase(),
                ts,
                ts,
                request.message());
    }

    public List<GroupEventsResponse.Event> groupEvents(
            String fingerprint, String service, String env, Instant from, Instant until,
            Instant beforeTime, Long beforeId, int limit) {
        String sql = """
                SELECT id, event_time, severity, message, trace_id, request_id
                FROM log_events
                WHERE fingerprint = ? AND service = ? AND env = ?
                  AND event_time >= ? AND event_time < ?
                """;
        List<Object> parameters = new ArrayList<>(List.of(
                fingerprint, service, env, Timestamp.from(ceilToMicros(from)), Timestamp.from(ceilToMicros(until))));
        if (beforeTime != null) {
            Instant cursorTime = ceilToMicros(beforeTime);
            if (cursorTime.equals(beforeTime)) {
                sql += " AND (event_time, id) < (?, ?)";
                parameters.add(Timestamp.from(cursorTime));
                parameters.add(beforeId);
            } else {
                sql += " AND event_time < ?";
                parameters.add(Timestamp.from(cursorTime));
            }
        }
        sql += " ORDER BY event_time DESC, id DESC LIMIT ?";
        parameters.add(limit);
        return jdbc.query(sql, (rs, rowNum) -> new GroupEventsResponse.Event(
                rs.getLong("id"),
                rs.getTimestamp("event_time").toInstant(),
                rs.getString("severity"),
                rs.getString("message"),
                rs.getString("trace_id"),
                rs.getString("request_id")), parameters.toArray());
    }

    /**
     * Returns up to 20 groups within the half-open interval [since, until).
     * Full minutes use aggregates; boundary minutes use raw events.
     */
    public List<TopGroupsResponse.GroupEntry> topGroups(Instant since, Instant until) {
        since = ceilToMicros(since);
        until = ceilToMicros(until);
        Instant firstFullMinute = since.truncatedTo(ChronoUnit.MINUTES);
        if (!firstFullMinute.equals(since)) {
            firstFullMinute = firstFullMinute.plus(1, ChronoUnit.MINUTES);
        }
        Instant endOfFullMinutes = until.truncatedTo(ChronoUnit.MINUTES);
        return jdbc.query("""
                WITH bounds AS (
                    SELECT CAST(? AS timestamptz) AS since,
                           CAST(? AS timestamptz) AS until,
                           CAST(? AS timestamptz) AS first_full_minute,
                           CAST(? AS timestamptz) AS end_of_full_minutes
                ), window_events AS (
                    SELECT a.fingerprint, a.service, a.env, a.severity,
                           a.normalized_message, a.sample_message, a.event_count
                    FROM fingerprint_minute_agg a CROSS JOIN bounds b
                    WHERE a.bucket_start >= b.first_full_minute
                      AND a.bucket_start < b.end_of_full_minutes
                    UNION ALL
                    SELECT e.fingerprint, e.service, e.env, e.severity,
                           e.normalized_message, e.message AS sample_message,
                           1::bigint AS event_count
                    FROM log_events e CROSS JOIN bounds b
                    WHERE e.event_time >= b.since AND e.event_time < b.until
                      AND (e.event_time < b.first_full_minute
                           OR e.event_time >= b.end_of_full_minutes)
                )
                SELECT
                    fingerprint,
                    service,
                    env,
                    MIN(severity)         AS severity,
                    MIN(normalized_message) AS normalized_message,
                    MIN(sample_message)   AS sample_message,
                    SUM(event_count)      AS total_count
                FROM window_events
                GROUP BY fingerprint, service, env
                ORDER BY total_count DESC, service, env, fingerprint
                LIMIT 20
                """,
                (rs, rowNum) -> new TopGroupsResponse.GroupEntry(
                        rs.getString("fingerprint"),
                        rs.getString("service"),
                        rs.getString("env"),
                        rs.getString("severity"),
                        rs.getString("normalized_message"),
                        rs.getString("sample_message"),
                        rs.getLong("total_count")),
                Timestamp.from(since), Timestamp.from(until),
                Timestamp.from(firstFullMinute), Timestamp.from(endOfFullMinutes));
    }

    private static Instant ceilToMicros(Instant instant) {
        // Stored timestamps have microsecond precision, so both half-open bounds round up.
        Instant truncated = instant.truncatedTo(ChronoUnit.MICROS);
        return truncated.equals(instant) ? instant : truncated.plus(1, ChronoUnit.MICROS);
    }
}
