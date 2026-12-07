package dev.signalflow.ingest.retention;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.format.DateTimeParseException;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "signalflow.retention.enabled", havingValue = "true")
public class RetentionConfiguration {

    @Bean
    RetentionJob retentionJob(JdbcTemplate jdbc, TransactionTemplate transactions,
                              @Value("${signalflow.retention.raw-days:0}") int rawDays,
                              @Value("${signalflow.retention.aggregate-days:0}") int aggregateDays,
                              @Value("${signalflow.retention.interval:PT1H}") String interval) {
        Duration delay;
        try {
            delay = Duration.parse(interval);
        } catch (DateTimeParseException e) {
            throw new IllegalStateException("Retention interval must be an ISO-8601 duration.", e);
        }
        if (delay.compareTo(Duration.ofMinutes(1)) < 0 || delay.compareTo(Duration.ofDays(7)) > 0) {
            throw new IllegalStateException("Retention interval must be between one minute and seven days.");
        }
        return new RetentionJob(jdbc, transactions, rawDays, aggregateDays);
    }
}
