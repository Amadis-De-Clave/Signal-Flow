package dev.signalflow.ingest.retention;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

public class RetentionJob {
    private static final Logger log = LoggerFactory.getLogger(RetentionJob.class);
    private static final int BATCH_SIZE = 1000;
    private static final int LOCK_NAMESPACE = 0x53464c57;
    private static final int LOCK_ID = 1;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final int rawDays;
    private final int aggregateDays;

    public record Result(boolean acquired, int rawDeleted, int aggregatesDeleted) {}

    public RetentionJob(JdbcTemplate jdbc, TransactionTemplate transactions, int rawDays, int aggregateDays) {
        if (rawDays < 2 || rawDays > 36500 || aggregateDays < rawDays || aggregateDays > 36500) {
            throw new IllegalStateException("Retention requires 2-36500 raw days and aggregate days between raw days and 36500.");
        }
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.rawDays = rawDays;
        this.aggregateDays = aggregateDays;
    }

    @Scheduled(fixedDelayString = "${signalflow.retention.interval:PT1H}",
            initialDelayString = "${signalflow.retention.interval:PT1H}")
    public void runScheduled() {
        Result result = runOnce(Instant.now());
        if (result.acquired()) {
            log.info("Retention batch completed rawDeleted={} aggregatesDeleted={}",
                    result.rawDeleted(), result.aggregatesDeleted());
        } else {
            log.info("Retention batch skipped because another instance holds the lock");
        }
    }

    public Result runOnce(Instant now) {
        Instant rawCutoff = now.minus(rawDays, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MICROS);
        Instant aggregateCutoff = now.minus(aggregateDays, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MINUTES);
        return Objects.requireNonNull(transactions.execute(status -> {
            Boolean acquired = jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(?, ?)",
                    Boolean.class, LOCK_NAMESPACE, LOCK_ID);
            if (!Boolean.TRUE.equals(acquired)) {
                return new Result(false, 0, 0);
            }
            int rawDeleted = jdbc.update("""
                    DELETE FROM log_events WHERE id IN (
                        SELECT id FROM log_events WHERE event_time < ?
                        ORDER BY event_time, id LIMIT ? FOR UPDATE SKIP LOCKED
                    )
                    """, Timestamp.from(rawCutoff), BATCH_SIZE);
            int aggregatesDeleted = jdbc.update("""
                    DELETE FROM fingerprint_minute_agg
                    WHERE (bucket_start, service, env, fingerprint) IN (
                        SELECT bucket_start, service, env, fingerprint
                        FROM fingerprint_minute_agg WHERE bucket_start < ?
                        ORDER BY bucket_start, service, env, fingerprint LIMIT ? FOR UPDATE SKIP LOCKED
                    )
                    """, Timestamp.from(aggregateCutoff), BATCH_SIZE);
            return new Result(true, rawDeleted, aggregatesDeleted);
        }));
    }
}
