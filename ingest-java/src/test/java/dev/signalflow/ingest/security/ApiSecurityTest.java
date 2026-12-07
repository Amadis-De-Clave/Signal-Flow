package dev.signalflow.ingest.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.signalflow.ingest.controller.GroupController;
import dev.signalflow.ingest.controller.LogController;
import dev.signalflow.ingest.dto.IngestResponse;
import dev.signalflow.ingest.dto.TopGroupsResponse;
import dev.signalflow.ingest.filter.CorrelationIdFilter;
import dev.signalflow.ingest.service.LogIngestionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(controllers = {GroupController.class, LogController.class, ApiSecurityTest.HealthController.class},
        properties = "signalflow.auth.api-key=0123456789abcdef0123456789abcdef")
@Import({ApiSecurityConfiguration.class, CorrelationIdFilter.class, ApiSecurityTest.HealthController.class})
class ApiSecurityTest {
    private static final String KEY = "0123456789abcdef0123456789abcdef";

    @Autowired MockMvc mockMvc;
    @MockBean LogIngestionService ingestionService;

    @RestController
    static class HealthController {
        @GetMapping("/actuator/health")
        String health() {
            return "UP";
        }
    }

    @Test
    void protectedEndpointsRequireTheConfiguredToken() throws Exception {
        mockMvc.perform(get("/api/v1/groups/top").header("X-Correlation-Id", "test-correlation"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.code").value("UNAUTHORIZED"))
                .andExpect(jsonPath("$.correlationId").value("test-correlation"));
        mockMvc.perform(get("/api/v1/groups/top").header("Authorization", "Bearer incorrect"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/groups/top")
                        .header("Authorization", "Bearer " + KEY, "Bearer other"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isUnauthorized());

        when(ingestionService.topGroups("15m")).thenReturn(new TopGroupsResponse("15m", List.of()));
        mockMvc.perform(get("/api/v1/groups/top").header("Authorization", "Bearer " + KEY))
                .andExpect(status().isOk()).andExpect(jsonPath("$.window").value("15m"));
        mockMvc.perform(get("/api/v1/groups/top"))
                .andExpect(status().isUnauthorized());
        String body = """
                {"timestamp":"2023-01-01T00:00:00Z","service":"svc","env":"test",
                 "severity":"ERROR","message":"error"}
                """;
        mockMvc.perform(post("/api/v1/logs").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isUnauthorized());
        when(ingestionService.ingest(any(), anyString())).thenReturn(new IngestResponse("fingerprint", "error"));
        mockMvc.perform(post("/api/v1/logs").header("Authorization", "Bearer " + KEY)
                        .header("Idempotency-Key", "test-key").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk()).andExpect(jsonPath("$.fingerprint").value("fingerprint"));
    }

    @Test
    void onlyHealthReadsBypassAuthentication() throws Exception {
        mockMvc.perform(get("/actuator/health")).andExpect(status().isOk());
        mockMvc.perform(post("/actuator/health")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/health/other")).andExpect(status().isUnauthorized());
        mockMvc.perform(post("/logout")).andExpect(status().isUnauthorized());
    }

    @Test
    void requiredAndMalformedKeysFailClosed() {
        assertThatThrownBy(() -> new ApiSecurityConfiguration("", true, new ObjectMapper()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new ApiSecurityConfiguration("weak", false, new ObjectMapper()))
                .isInstanceOf(IllegalStateException.class);
    }
}
