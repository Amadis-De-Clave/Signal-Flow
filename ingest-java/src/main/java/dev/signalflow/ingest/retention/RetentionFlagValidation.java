package dev.signalflow.ingest.retention;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class RetentionFlagValidation {
    RetentionFlagValidation(@Value("${signalflow.retention.enabled:false}") String enabled) {
        if (!"true".equalsIgnoreCase(enabled) && !"false".equalsIgnoreCase(enabled)) {
            throw new IllegalStateException("SIGNALFLOW_RETENTION_ENABLED must be true or false.");
        }
    }
}
