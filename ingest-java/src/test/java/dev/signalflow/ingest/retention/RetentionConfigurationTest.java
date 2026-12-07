package dev.signalflow.ingest.retention;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.ScheduledAnnotationBeanPostProcessor;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class RetentionConfigurationTest {
    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(RetentionConfiguration.class, RetentionFlagValidation.class)
            .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
            .withBean(TransactionTemplate.class, () -> mock(TransactionTemplate.class));

    @Test
    void disabledUnlessExplicitlyEnabled() {
        context.run(result -> assertThat(result).doesNotHaveBean(RetentionJob.class));
    }

    @Test
    void enabledWithExplicitValidPeriods() {
        context.withPropertyValues("signalflow.retention.enabled=true",
                        "signalflow.retention.raw-days=2", "signalflow.retention.aggregate-days=3")
                .run(result -> {
                    assertThat(result).hasSingleBean(RetentionJob.class);
                    assertThat(result.getBean(ScheduledAnnotationBeanPostProcessor.class).getScheduledTasks())
                            .hasSize(1);
                });
    }

    @Test
    void invalidPeriodsAndIntervalFailStartup() {
        context.withPropertyValues("signalflow.retention.enabled=true")
                .run(result -> assertThat(result).hasFailed());
        context.withPropertyValues("signalflow.retention.enabled=true",
                        "signalflow.retention.raw-days=2", "signalflow.retention.aggregate-days=1")
                .run(result -> assertThat(result).hasFailed());
        context.withPropertyValues("signalflow.retention.enabled=true",
                        "signalflow.retention.raw-days=2", "signalflow.retention.aggregate-days=3",
                        "signalflow.retention.interval=PT1S")
                .run(result -> assertThat(result).hasFailed());
        context.withPropertyValues("signalflow.retention.enabled=treu")
                .run(result -> assertThat(result).hasFailed());
    }
}
