package dev.signalflow.ingest;

import dev.signalflow.ingest.dto.LogRequest;
import dev.signalflow.ingest.dto.TopGroupsResponse;
import dev.signalflow.ingest.repository.LogEventRepository;
import dev.signalflow.ingest.service.LogIngestionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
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
