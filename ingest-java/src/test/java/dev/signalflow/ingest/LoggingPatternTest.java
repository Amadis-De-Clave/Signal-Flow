package dev.signalflow.ingest;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.ConsoleAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.signalflow.ingest.logging.JsonLogEncoder;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LoggingPatternTest {
    @Test
    void configuredEncoderEscapesUntrustedTextAndExceptionsAsJson() throws Exception {
        LoggerContext context = new LoggerContext();
        try {
            JoranConfigurator configurator = new JoranConfigurator();
            configurator.setContext(context);
            configurator.doConfigure(getClass().getResource("/logback-spring.xml"));
            var root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
            var configuredAppender = root.getAppender("CONSOLE");
            assertThat(configuredAppender).isInstanceOf(ConsoleAppender.class);
            var appender = (ConsoleAppender<?>) configuredAppender;
            assertThat(appender.getEncoder()).isInstanceOf(JsonLogEncoder.class);
            JsonLogEncoder encoder = (JsonLogEncoder) appender.getEncoder();
            LoggingEvent event = new LoggingEvent();
            event.setLoggerName("test");
            event.setLevel(Level.INFO);
            event.setMessage("path C:\\temp\\file \"quoted\"\nnext\tline");
            event.setMDCPropertyMap(Map.of("correlationId", "a\\b\"c"));
            event.setThrowableProxy(new ThrowableProxy(new IllegalStateException("line1\nline2\\path")));
            JsonNode json = new ObjectMapper().readTree(encoder.encode(event));
            assertThat(json.get("message").asText()).isEqualTo("path C:\\temp\\file \"quoted\"\nnext\tline");
            assertThat(json.path("correlationId").asText()).isEqualTo("a\\b\"c");
            assertThat(json.path("exception").asText()).contains("line1\nline2\\path");
        } finally {
            context.stop();
        }
    }
}
