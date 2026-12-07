package dev.signalflow.ingest.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.signalflow.ingest.dto.ErrorResponse;
import dev.signalflow.ingest.exception.ErrorCode;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;

@Configuration
public class ApiSecurityConfiguration {
    private static final Logger log = LoggerFactory.getLogger(ApiSecurityConfiguration.class);
    private final String apiKey;
    private final ObjectMapper objectMapper;

    public ApiSecurityConfiguration(@Value("${signalflow.auth.api-key:}") String apiKey,
                                    @Value("${signalflow.auth.required:false}") boolean required,
                                    ObjectMapper objectMapper) {
        if (required && apiKey.isEmpty()) {
            throw new IllegalStateException("SIGNALFLOW_API_KEY must be configured when authentication is required.");
        }
        if (!apiKey.isEmpty() && !apiKey.matches("[A-Za-z0-9._~-]{32,128}")) {
            throw new IllegalStateException("SIGNALFLOW_API_KEY must be 32-128 URL-safe ASCII characters.");
        }
        if (apiKey.isEmpty()) {
            log.warn("API authentication is disabled; use only in a trusted local environment");
        }
        this.apiKey = apiKey;
        this.objectMapper = objectMapper;
    }

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http.csrf(csrf -> csrf.disable())
                .requestCache(cache -> cache.disable())
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .httpBasic(basic -> basic.disable())
                .formLogin(form -> form.disable())
                .logout(logout -> logout.disable())
                .exceptionHandling(errors -> errors.authenticationEntryPoint((request, response, exception) -> {
                    response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                    response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                    response.setHeader("WWW-Authenticate", "Bearer");
                    objectMapper.writeValue(response.getOutputStream(), new ErrorResponse(
                            ErrorCode.UNAUTHORIZED.name(), "A valid bearer token is required.",
                            Map.of(), MDC.get("correlationId"), Instant.now()));
                }));

        if (apiKey.isEmpty()) {
            http.authorizeHttpRequests(authorize -> authorize.anyRequest().permitAll());
        } else {
            http.authorizeHttpRequests(authorize -> authorize
                    .requestMatchers(HttpMethod.GET, "/actuator/health", "/actuator/health/liveness",
                            "/actuator/health/readiness").permitAll()
                    .requestMatchers(HttpMethod.HEAD, "/actuator/health", "/actuator/health/liveness",
                            "/actuator/health/readiness").permitAll()
                    .anyRequest().authenticated())
                    .addFilterBefore(new BearerKeyFilter(apiKey), AnonymousAuthenticationFilter.class);
        }
        return http.build();
    }

    private static class BearerKeyFilter extends OncePerRequestFilter {
        private final byte[] expected;

        BearerKeyFilter(String apiKey) {
            expected = apiKey.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                        FilterChain chain) throws ServletException, IOException {
            List<String> headers = Collections.list(request.getHeaders("Authorization"));
            if (headers.size() == 1) {
                String header = headers.get(0);
                if (header.length() > 7 && header.regionMatches(true, 0, "Bearer ", 0, 7)
                        && MessageDigest.isEqual(expected, header.substring(7).getBytes(StandardCharsets.UTF_8))) {
                    var context = SecurityContextHolder.createEmptyContext();
                    context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(
                            "api-client", null, List.of()));
                    SecurityContextHolder.setContext(context);
                }
            }
            chain.doFilter(request, response);
        }
    }
}
