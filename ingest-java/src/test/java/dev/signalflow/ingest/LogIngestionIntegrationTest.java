package dev.signalflow.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.ConsoleAppender;
import dev.signalflow.ingest.dto.LogRequest;
import dev.signalflow.ingest.dto.IngestResponse;
import dev.signalflow.ingest.dto.TopGroupsResponse;
import dev.signalflow.ingest.exception.DatabaseException;
import dev.signalflow.ingest.exception.IdempotencyConflictException;
import dev.signalflow.ingest.repository.LogEventRepository;
import dev.signalflow.ingest.logging.JsonLogEncoder;
import dev.signalflow.ingest.retention.RetentionJob;
import dev.signalflow.ingest.service.LogIngestionService;
import org.junit.jupiter.api.Test;
import org.flywaydb.core.Flyway;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class LogIngestionIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @DynamicPropertySource
    static void overrideDataSource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    MockMvc mockMvc;

    @Autowired
    LogIngestionService ingestionService;

    @Autowired
    LogEventRepository repository;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    ApplicationContext applicationContext;

    @Test
    void applicationUsesJsonLogEncoder() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        var appender = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).getAppender("CONSOLE");
        assertThat(appender).isInstanceOf(ConsoleAppender.class);
        assertThat(((ConsoleAppender<?>) appender).getEncoder()).isInstanceOf(JsonLogEncoder.class);
    }

    @Test
    void retentionIsDisabledByDefault() {
        assertThat(applicationContext.getBeansOfType(RetentionJob.class)).isEmpty();
    }

    @Test
    void retentionDeletesOnlyOldEventsAndKeepsIdempotencyKeys() {
        Instant now = Instant.parse("2001-01-10T12:00:30Z");
        LogRequest old = new LogRequest(Instant.parse("2001-01-05T00:00:00Z"),
                "retention-test", "prod", "ERROR", "Order 1 failed", null, null);
        IngestResponse response = ingestionService.ingest(old, "retention-preserved-key");
        ingestAt("retention-test", "prod", "2001-01-07T11:59:59Z");
        ingestAt("retention-test", "prod", "2001-01-07T12:00:00Z");
        ingestAt("retention-test", "prod", "2001-01-08T00:00:00Z");
        ingestAt("retention-test", "prod", "2001-01-09T00:00:00Z");

        RetentionJob.Result result = new RetentionJob(jdbc, transactions, 2, 3).runOnce(now);
        assertThat(result.acquired()).isTrue();
        assertThat(result.rawDeleted()).isEqualTo(4);
        assertThat(result.aggregatesDeleted()).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'retention-test'",
                Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM fingerprint_minute_agg WHERE service = 'retention-test'",
                Long.class)).isEqualTo(3L);
        assertThat(ingestionService.ingest(old, "retention-preserved-key")).isEqualTo(response);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'retention-test'",
                Long.class)).isEqualTo(1L);
    }

    @Test
    void retentionRollsBackRawDeletionIfAggregateDeletionFails() {
        ingestAt("retention-rollback", "prod", "2000-01-01T00:00:00Z");
        jdbc.execute("""
                CREATE FUNCTION reject_test_retention() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF OLD.service = 'retention-rollback' THEN
                        RAISE EXCEPTION 'test aggregate deletion failure';
                    END IF;
                    RETURN OLD;
                END
                $$
                """);
        jdbc.execute("""
                CREATE TRIGGER reject_test_retention
                BEFORE DELETE ON fingerprint_minute_agg
                FOR EACH ROW EXECUTE FUNCTION reject_test_retention()
                """);
        try {
            assertThatThrownBy(() -> new RetentionJob(jdbc, transactions, 2, 3)
                    .runOnce(Instant.parse("2000-01-10T00:00:00Z")))
                    .isInstanceOf(DataAccessException.class);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'retention-rollback'",
                    Long.class)).isEqualTo(1L);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM fingerprint_minute_agg WHERE service = 'retention-rollback'",
                    Long.class)).isEqualTo(1L);
        } finally {
            jdbc.execute("DROP TRIGGER reject_test_retention ON fingerprint_minute_agg");
            jdbc.execute("DROP FUNCTION reject_test_retention()");
            jdbc.update("DELETE FROM log_events WHERE service = 'retention-rollback'");
            jdbc.update("DELETE FROM fingerprint_minute_agg WHERE service = 'retention-rollback'");
        }
    }

    @Test
    void retentionSkipsWhenAnotherInstanceHoldsTheDatabaseLock() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            transactions.executeWithoutResult(status -> {
                jdbc.queryForObject("SELECT pg_advisory_xact_lock(?, ?)", Object.class, 0x53464c57, 1);
                Future<RetentionJob.Result> result = executor.submit(() ->
                        new RetentionJob(jdbc, transactions, 2, 3).runOnce(Instant.parse("2001-01-10T12:00:00Z")));
                try {
                    assertThat(result.get(10, TimeUnit.SECONDS).acquired()).isFalse();
                } catch (Exception e) {
                    throw new AssertionError("Concurrent retention check failed", e);
                }
            });
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void ingestSingleLogReturnsFingerprint() throws Exception {
        String body = logJson("checkout", "prod", "ERROR",
                "NullPointerException processing order 12345");

        mockMvc.perform(post("/api/v1/logs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.fingerprint").isNotEmpty())
                .andExpect(jsonPath("$.normalizedMessage").value(
                        "nullpointerexception processing order <NUM>"));
    }

    @Test
    void idempotencyKeyReplaysOriginalResponseAndRejectsDifferentPayload() throws Exception {
        String body = """
                {"timestamp":"2023-01-01T00:00:00Z","service":"idempotency-http","env":"prod",
                 "severity":"ERROR","message":"Order 12 failed","traceId":"trace-a"}
                """;
        String first = mockMvc.perform(post("/api/v1/logs")
                        .header("Idempotency-Key", "http-replay-1")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        String second = mockMvc.perform(post("/api/v1/logs")
                        .header("Idempotency-Key", "http-replay-1")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertThat(objectMapper.readTree(second)).isEqualTo(objectMapper.readTree(first));

        mockMvc.perform(post("/api/v1/logs").header("Idempotency-Key", "http-replay-1")
                        .contentType(MediaType.APPLICATION_JSON).content(body.replace("trace-a", "trace-b")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_CONFLICT"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'idempotency-http'",
                Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT sum(event_count) FROM fingerprint_minute_agg WHERE service = 'idempotency-http'",
                Long.class)).isEqualTo(1L);
    }

    @Test
    void idempotencyKeyValidationRejectsInvalidValues() throws Exception {
        String body = logJson("key-validation", "prod", "ERROR", "failed");
        for (String key : List.of("", "with spaces", "x".repeat(129))) {
            mockMvc.perform(post("/api/v1/logs").header("Idempotency-Key", key)
                            .contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest());
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'key-validation'",
                Long.class)).isZero();
    }

    @Test
    void concurrentRequestsWithSameKeyCommitOnce() throws Exception {
        LogRequest request = new LogRequest(Instant.parse("2023-01-02T00:00:00Z"),
                "idempotency-concurrent", "prod", "ERROR", "Order 42 failed", null, null);
        int count = 8;
        ExecutorService executor = Executors.newFixedThreadPool(count);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<IngestResponse>> results = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                results.add(executor.submit(() -> {
                    start.await();
                    return ingestionService.ingest(request, "concurrent-key");
                }));
            }
            start.countDown();
            IngestResponse first = results.get(0).get();
            for (Future<IngestResponse> result : results) {
                assertThat(result.get()).isEqualTo(first);
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'idempotency-concurrent'",
                Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT sum(event_count) FROM fingerprint_minute_agg WHERE service = 'idempotency-concurrent'",
                Long.class)).isEqualTo(1L);
    }

    @Test
    void concurrentDifferentPayloadsWithSameKeyHaveOneWinner() throws Exception {
        LogRequest first = new LogRequest(Instant.parse("2023-01-05T00:00:00Z"),
                "idempotency-race", "prod", "ERROR", "first", null, null);
        LogRequest second = new LogRequest(Instant.parse("2023-01-05T00:00:00Z"),
                "idempotency-race", "prod", "ERROR", "second", null, null);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<IngestResponse> a = executor.submit(() -> {
                start.await();
                return ingestionService.ingest(first, "competing-key");
            });
            Future<IngestResponse> b = executor.submit(() -> {
                start.await();
                return ingestionService.ingest(second, "competing-key");
            });
            start.countDown();
            int successes = 0;
            int conflicts = 0;
            for (Future<IngestResponse> result : List.of(a, b)) {
                try {
                    result.get();
                    successes++;
                } catch (ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(IdempotencyConflictException.class);
                    conflicts++;
                }
            }
            assertThat(successes).isEqualTo(1);
            assertThat(conflicts).isEqualTo(1);
        } finally {
            executor.shutdownNow();
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM log_events WHERE service = 'idempotency-race'",
                Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT sum(event_count) FROM fingerprint_minute_agg WHERE service = 'idempotency-race'",
                Long.class)).isEqualTo(1L);
    }

    @Test
    void migrationUpgradesExistingSchemaWithoutRemovingEvents() {
        Flyway.configure().dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .schemas("flyway_upgrade_test").target("1").load().migrate();
        jdbc.update("""
                INSERT INTO flyway_upgrade_test.log_events
                    (event_time, service, env, severity, message, normalized_message, fingerprint)
                VALUES (?, 'upgrade', 'prod', 'ERROR', 'message', 'message', ?)
                """, java.sql.Timestamp.from(Instant.parse("2023-01-01T00:00:00Z")), "a".repeat(64));
        Flyway.configure().dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .schemas("flyway_upgrade_test").load().migrate();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM flyway_upgrade_test.log_events", Long.class))
                .isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM flyway_upgrade_test.ingestion_idempotency", Long.class))
                .isZero();
    }

    @Test
    void failedIngestionDoesNotReserveIdempotencyKey() {
        LogRequest request = new LogRequest(Instant.parse("2023-01-03T00:00:00Z"),
                "idempotency-rollback", "prod", "ERROR", "failed", null, null);
        jdbc.execute("""
                ALTER TABLE fingerprint_minute_agg
                ADD CONSTRAINT test_reject_idempotent CHECK (service <> 'idempotency-rollback')
                """);
        try {
            assertThatThrownBy(() -> ingestionService.ingest(request, "rollback-key"))
                    .isInstanceOf(DatabaseException.class);
            assertThat(jdbc.queryForObject(
                    "SELECT count(*) FROM ingestion_idempotency WHERE idempotency_key = 'rollback-key'",
                    Long.class)).isZero();
            assertThat(jdbc.queryForObject(
                    "SELECT count(*) FROM log_events WHERE service = 'idempotency-rollback'",
                    Long.class)).isZero();
        } finally {
            jdbc.execute("ALTER TABLE fingerprint_minute_agg DROP CONSTRAINT test_reject_idempotent");
        }
        ingestionService.ingest(request, "rollback-key");
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM log_events WHERE service = 'idempotency-rollback'", Long.class)).isEqualTo(1L);
    }

    @Test
    void topGroupsReflectsIngestedEvents() throws Exception {
        // Ingest the same logical error twice
        String body = logJson("payments", "prod", "ERROR", "DB connection timeout after 30s");
        mockMvc.perform(post("/api/v1/logs").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk());
        mockMvc.perform(post("/api/v1/logs").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/groups/top?window=1h"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.window").value("1h"))
                .andExpect(jsonPath("$.groups[0].service").value("payments"))
                .andExpect(jsonPath("$.groups[0].count").value(2));
    }

    @Test
    void missingRequiredFieldReturns400() throws Exception {
        // No message field
        String body = """
                {
                  "timestamp": "%s",
                  "service": "checkout",
                  "env": "prod",
                  "severity": "ERROR"
                }
                """.formatted(Instant.now());

        mockMvc.perform(post("/api/v1/logs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details.message").isNotEmpty());
    }

    @Test
    void missingTimestampReturns400() throws Exception {
        String body = """
                {
                  "service": "checkout",
                  "env": "prod",
                  "severity": "ERROR",
                  "message": "some error"
                }
                """;

        mockMvc.perform(post("/api/v1/logs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details.timestamp").isNotEmpty());
    }

    @Test
    void unsupportedWindowReturns400() throws Exception {
        mockMvc.perform(get("/api/v1/groups/top?window=bad"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").isNotEmpty());
    }

    @Test
    void topGroupsSeparatesEnvironmentsAndUsesExactWindowBoundaries() {
        String service = "boundary-test";
        ingestAt(service, "prod", "2020-01-01T12:00:29Z");
        ingestAt(service, "prod", "2020-01-01T12:00:30Z");
        ingestAt(service, "prod", "2020-01-01T12:01:10Z");
        ingestAt(service, "prod", "2020-01-01T12:02:29Z");
        ingestAt(service, "prod", "2020-01-01T12:02:30Z");
        ingestAt(service, "prod", "2020-01-01T12:03:00Z");
        ingestAt(service, "staging", "2020-01-01T12:01:20Z");

        List<TopGroupsResponse.GroupEntry> groups = repository.topGroups(
                Instant.parse("2020-01-01T12:00:30Z"),
                Instant.parse("2020-01-01T12:02:30Z"));

        assertThat(groups).filteredOn(g -> g.service().equals(service))
                .extracting(TopGroupsResponse.GroupEntry::env, TopGroupsResponse.GroupEntry::count)
                .containsExactlyInAnyOrder(
                        tuple("prod", 3L),
                        tuple("staging", 1L));
    }

    @Test
    void topGroupsIncludesStartAndExcludesEndAtMinuteBoundaries() {
        String service = "aligned-minute-test";
        ingestAt(service, "prod", "2020-01-03T11:59:59Z");
        ingestAt(service, "prod", "2020-01-03T12:00:00Z");
        ingestAt(service, "prod", "2020-01-03T12:00:59Z");
        ingestAt(service, "prod", "2020-01-03T12:01:00Z");

        List<TopGroupsResponse.GroupEntry> groups = repository.topGroups(
                Instant.parse("2020-01-03T12:00:00Z"),
                Instant.parse("2020-01-03T12:01:00Z"));

        assertThat(groups).filteredOn(g -> g.service().equals(service))
                .singleElement().extracting(TopGroupsResponse.GroupEntry::count).isEqualTo(2L);
    }

    @Test
    void topGroupsHandlesWindowWithinOneMinuteWithoutDoubleCounting() {
        String service = "same-minute-test";
        ingestAt(service, "prod", "2020-01-02T12:00:10Z");
        ingestAt(service, "prod", "2020-01-02T12:00:20Z");
        ingestAt(service, "prod", "2020-01-02T12:00:30Z");
        ingestAt(service, "prod", "2020-01-02T12:00:40Z");

        List<TopGroupsResponse.GroupEntry> groups = repository.topGroups(
                Instant.parse("2020-01-02T12:00:20Z"),
                Instant.parse("2020-01-02T12:00:40Z"));

        assertThat(groups).filteredOn(g -> g.service().equals(service))
                .singleElement().extracting(TopGroupsResponse.GroupEntry::count).isEqualTo(2L);
    }

    @Test
    void roundedTimestampAndAggregateUseTheSameMinute() {
        ingestAt("microsecond-rounding", "prod", "2020-01-05T12:00:59.999999900Z");
        List<TopGroupsResponse.GroupEntry> groups = repository.topGroups(
                Instant.parse("2020-01-05T12:01:00Z"),
                Instant.parse("2020-01-05T12:02:00Z"));
        assertThat(groups).filteredOn(g -> g.service().equals("microsecond-rounding"))
                .singleElement().extracting(TopGroupsResponse.GroupEntry::count).isEqualTo(1L);
    }

    @Test
    void subMicrosecondBoundsAndCursorCompareAgainstStoredTimestampsExactly() {
        String service = "microsecond-bounds";
        String fingerprint = ingestEvent(service, "prod", "2020-01-06T12:00:10.000000Z", "Order 1 failed", "zero");
        ingestEvent(service, "prod", "2020-01-06T12:00:10.000001Z", "Order 2 failed", "one");
        ingestEvent(service, "prod", "2020-01-06T12:00:10.000002Z", "Order 3 failed", "two");
        Instant from = Instant.parse("2020-01-06T12:00:10.000000001Z");
        Instant until = Instant.parse("2020-01-06T12:00:10.000001001Z");

        assertThat(repository.topGroups(from, until))
                .filteredOn(g -> g.service().equals(service))
                .singleElement().extracting(TopGroupsResponse.GroupEntry::count).isEqualTo(1L);
        assertThat(repository.groupEvents(fingerprint, service, "prod", from, until, null, null, 10))
                .extracting(e -> e.requestId()).containsExactly("one");
        assertThat(repository.groupEvents(fingerprint, service, "prod",
                        Instant.parse("2020-01-06T12:00:00Z"), Instant.parse("2020-01-06T12:01:00Z"),
                        until, 1L, 10))
                .extracting(e -> e.requestId()).containsExactly("one", "zero");
    }

    @Test
    void groupEventsFiltersAndPaginatesTiedTimestamps() throws Exception {
        String service = "events-test";
        String from = "2021-01-01T00:00:00Z";
        String until = "2021-01-01T01:00:00Z";
        String fp = ingestEvent(service, "prod", "2021-01-01T00:20:00Z", "Order 1 failed", "old");
        ingestEvent(service, "prod", "2021-01-01T00:30:00Z", "Order 2 failed", "tie-one");
        ingestEvent(service, "prod", "2021-01-01T00:30:00Z", "Order 3 failed", "tie-two");
        ingestEvent(service, "staging", "2021-01-01T00:40:00Z", "Order 4 failed", "other-env");
        ingestEvent(service, "prod", until, "Order 5 failed", "end");
        ingestEvent(service, "prod", "2020-12-31T23:59:59Z", "Order 6 failed", "before");
        ingestEvent(service, "prod", "2021-01-01T00:45:00Z", "Payment failed", "other-group");

        String firstBody = mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", service).param("env", "prod")
                        .param("from", from).param("until", until).param("limit", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events.length()").value(1))
                .andExpect(jsonPath("$.events[0].requestId").value("tie-two"))
                .andExpect(jsonPath("$.events[0].traceId").value("trace-tie-two"))
                .andExpect(jsonPath("$.nextCursor.id").isNumber())
                .andReturn().getResponse().getContentAsString();
        JsonNode cursor = objectMapper.readTree(firstBody).get("nextCursor");

        String secondBody = mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", service).param("env", "prod")
                        .param("from", from).param("until", until).param("limit", "1")
                        .param("beforeTime", cursor.get("timestamp").asText())
                        .param("beforeId", cursor.get("id").asText()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events.length()").value(1))
                .andExpect(jsonPath("$.events[0].requestId").value("tie-one"))
                .andReturn().getResponse().getContentAsString();
        cursor = objectMapper.readTree(secondBody).get("nextCursor");

        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", service).param("env", "prod")
                        .param("from", from).param("until", until).param("limit", "1")
                        .param("beforeTime", cursor.get("timestamp").asText())
                        .param("beforeId", cursor.get("id").asText()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events.length()").value(1))
                .andExpect(jsonPath("$.events[0].requestId").value("old"))
                .andExpect(jsonPath("$.nextCursor").doesNotExist());
    }

    @Test
    void groupEventsRejectsInvalidQueries() throws Exception {
        String fp = "a".repeat(64);
        String from = "2021-01-01T00:00:00Z";
        String until = "2021-01-01T01:00:00Z";
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", "bad")
                        .param("service", "svc").param("env", "prod")
                        .param("from", from).param("until", until))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("env", "prod").param("from", from).param("until", until))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", until).param("until", from))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", from).param("until", until).param("limit", "101"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", from).param("until", until).param("beforeTime", from))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", from).param("until", until)
                        .param("beforeTime", from).param("beforeId", "0"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", "not-a-time").param("until", until))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/groups/{fingerprint}/events", fp)
                        .param("service", "svc").param("env", "prod")
                        .param("from", from).param("until", until))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events.length()").value(0))
                .andExpect(jsonPath("$.nextCursor").doesNotExist());
    }

    @Test
    void aggregateFailureRollsBackRawEvent() {
        jdbc.execute("""
                ALTER TABLE fingerprint_minute_agg
                ADD CONSTRAINT test_reject_aggregate CHECK (service <> 'rollback-test')
                """);
        try {
            assertThatThrownBy(() -> ingestAt("rollback-test", "prod", "2022-01-01T00:00:00Z"))
                    .isInstanceOf(DatabaseException.class);
            assertThat(jdbc.queryForObject(
                    "SELECT count(*) FROM log_events WHERE service = 'rollback-test'", Long.class)).isZero();
            assertThat(jdbc.queryForObject(
                    "SELECT count(*) FROM fingerprint_minute_agg WHERE service = 'rollback-test'", Long.class)).isZero();
        } finally {
            jdbc.execute("ALTER TABLE fingerprint_minute_agg DROP CONSTRAINT test_reject_aggregate");
        }
    }

    @Test
    void concurrentIngestKeepsRawAndAggregateCountsConsistent() throws Exception {
        int count = 24;
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            List<Callable<Void>> requests = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                requests.add(() -> {
                    ingestAt("concurrency-test", "prod", "2022-01-02T00:00:00Z");
                    return null;
                });
            }
            for (Future<Void> result : executor.invokeAll(requests)) {
                result.get();
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM log_events WHERE service = 'concurrency-test'", Long.class))
                .isEqualTo((long) count);
        assertThat(jdbc.queryForObject(
                "SELECT sum(event_count) FROM fingerprint_minute_agg WHERE service = 'concurrency-test'", Long.class))
                .isEqualTo((long) count);
    }

    @Test
    void aggregateTracksFirstAndLastSeenForOutOfOrderEvents() {
        ingestAt("out-of-order-test", "prod", "2022-01-04T00:00:40Z");
        ingestAt("out-of-order-test", "prod", "2022-01-04T00:00:10Z");
        var result = jdbc.queryForMap("""
                SELECT first_seen, last_seen, event_count FROM fingerprint_minute_agg
                WHERE service = 'out-of-order-test'
                """);
        assertThat(((java.sql.Timestamp) result.get("first_seen")).toInstant())
                .isEqualTo(Instant.parse("2022-01-04T00:00:10Z"));
        assertThat(((java.sql.Timestamp) result.get("last_seen")).toInstant())
                .isEqualTo(Instant.parse("2022-01-04T00:00:40Z"));
        assertThat(result.get("event_count")).isEqualTo(2L);
    }

    private String ingestEvent(String service, String env, String timestamp, String message, String requestId) {
        return ingestionService.ingest(new LogRequest(Instant.parse(timestamp), service, env, "ERROR",
                message, "trace-" + requestId, requestId)).fingerprint();
    }

    private void ingestAt(String service, String env, String timestamp) {
        ingestionService.ingest(new LogRequest(Instant.parse(timestamp), service, env, "ERROR",
                "Order 42 failed", null, null));
    }

    // --- helpers ---

    private String logJson(String service, String env, String severity, String message) {
        return """
                {
                  "timestamp": "%s",
                  "service": "%s",
                  "env": "%s",
                  "severity": "%s",
                  "message": "%s"
                }
                """.formatted(Instant.now(), service, env, severity, message);
    }
}
