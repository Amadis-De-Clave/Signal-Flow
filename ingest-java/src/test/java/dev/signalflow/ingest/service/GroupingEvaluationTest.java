package dev.signalflow.ingest.service;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GroupingEvaluationTest {

    private record Example(String left, String right, boolean sameIssue) {}

    // Illustrative, hand-labeled pairs; not a representative production dataset.
    private static final List<Example> EXAMPLES = List.of(
            new Example("Order 123 failed", "order 456 FAILED", true),
            new Example("User 12 not found", "User 98 not found", true),
            new Example("Trace f47ac10b-58cc-4372-a567-0e02b2c3d479 failed",
                    "Trace 123e4567-e89b-12d3-a456-426614174000 failed", true),
            new Example("Connection   refused", "connection refused", true),
            new Example("Timeout after 30s", "Timeout after 60s", true),
            new Example("Timeout after 100ms", "Timeout after 200ms", true),
            new Example("HTTP status 404", "HTTP status 500", false),
            new Example("HTTP 401 response", "HTTP 403 response", false),
            new Example("Connection refused", "Connection timed out", false),
            new Example("Payment declined: insufficient funds", "Payment declined: expired card", false),
            new Example("Database read failed", "Database write failed", false),
            new Example("Order 1 failed", "Order 1 succeeded", false)
    );

    @Test
    void reportPairwiseGroupingQuality() {
        NormalizationService normalization = new NormalizationService();
        FingerprintService fingerprinting = new FingerprintService();
        int truePositives = 0;
        int falsePositives = 0;
        int falseNegatives = 0;
        int positives = 0;
        int negatives = 0;

        for (Example example : EXAMPLES) {
            String left = fingerprinting.fingerprint("evaluation", normalization.normalize(example.left()), "ERROR");
            String right = fingerprinting.fingerprint("evaluation", normalization.normalize(example.right()), "ERROR");
            boolean grouped = left.equals(right);
            if (example.sameIssue()) {
                positives++;
                if (grouped) {
                    truePositives++;
                } else {
                    falseNegatives++;
                }
            } else {
                negatives++;
                if (grouped) {
                    falsePositives++;
                }
            }
            if (grouped != example.sameIssue()) {
                System.out.printf("Grouping mismatch (same issue: %s): [%s] / [%s]%n",
                        example.sameIssue(), example.left(), example.right());
            }
        }

        assertThat(positives).isPositive();
        assertThat(negatives).isPositive();
        double precision = truePositives + falsePositives == 0 ? 0
                : (double) truePositives / (truePositives + falsePositives);
        double recall = (double) truePositives / positives;
        System.out.printf("Grouping evaluation: pairs=%d TP=%d FP=%d FN=%d precision=%.3f recall=%.3f%n",
                EXAMPLES.size(), truePositives, falsePositives, falseNegatives, precision, recall);
    }
}
