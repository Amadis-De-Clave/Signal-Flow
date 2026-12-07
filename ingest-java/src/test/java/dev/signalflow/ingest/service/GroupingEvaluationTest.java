package dev.signalflow.ingest.service;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class GroupingEvaluationTest {

    private record Example(String left, String right, boolean sameIssue) {}

    private static final Pattern HTTP_CODE = Pattern.compile("\\bhttp\\s+(?:status\\s+)?([1-5]\\d\\d)\\b");
    private static final Pattern DURATION = Pattern.compile("\\b\\d+(ms|s)\\b");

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
            new Example("timeout threshold 30s exceeded", "timeout threshold 60s exceeded", false),
            new Example("response status 404", "response status 500", false),
            new Example("Connection refused", "Connection timed out", false),
            new Example("Payment declined: insufficient funds", "Payment declined: expired card", false),
            new Example("Database read failed", "Database write failed", false),
            new Example("Order 1 failed", "Order 1 succeeded", false)
    );

    @Test
    void reportPairwiseGroupingQuality() {
        NormalizationService normalization = new NormalizationService();
        FingerprintService fingerprinting = new FingerprintService();
        evaluate("baseline", normalization::normalize, fingerprinting);
        evaluate("experimental", raw -> normalization.normalize(experimentalPreprocess(raw)), fingerprinting);
    }

    @Test
    void experimentalRulesAreLimitedToTheEvaluation() {
        assertThat(experimentalPreprocess("HTTP status 404"))
                .isNotEqualTo(experimentalPreprocess("HTTP status 500"));
        assertThat(experimentalPreprocess("timeout after 30s"))
                .isEqualTo(experimentalPreprocess("timeout after 60s"));
    }

    private static String experimentalPreprocess(String message) {
        String lower = message.toLowerCase(Locale.ROOT);
        String protectedCodes = HTTP_CODE.matcher(lower).replaceAll(match -> {
            String code = match.group(1);
            StringBuilder letters = new StringBuilder();
            for (int i = 0; i < code.length(); i++) {
                letters.append((char) ('a' + code.charAt(i) - '0'));
            }
            return match.group().replace(code, letters.toString());
        });
        return DURATION.matcher(protectedCodes).replaceAll("duration$1");
    }

    private void evaluate(String name, Function<String, String> normalize, FingerprintService fingerprinting) {
        int truePositives = 0;
        int falsePositives = 0;
        int falseNegatives = 0;
        int positives = 0;
        int negatives = 0;

        for (Example example : EXAMPLES) {
            String left = fingerprinting.fingerprint("evaluation", normalize.apply(example.left()), "ERROR");
            String right = fingerprinting.fingerprint("evaluation", normalize.apply(example.right()), "ERROR");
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
                System.out.printf("%s mismatch (same issue: %s): [%s] / [%s]%n",
                        name, example.sameIssue(), example.left(), example.right());
            }
        }

        assertThat(positives).isPositive();
        assertThat(negatives).isPositive();
        double precision = truePositives + falsePositives == 0 ? 0
                : (double) truePositives / (truePositives + falsePositives);
        double recall = (double) truePositives / positives;
        double f1 = precision + recall == 0 ? 0 : 2 * precision * recall / (precision + recall);
        System.out.printf("%s grouping evaluation: pairs=%d TP=%d FP=%d FN=%d precision=%.3f recall=%.3f F1=%.3f%n",
                name, EXAMPLES.size(), truePositives, falsePositives, falseNegatives, precision, recall, f1);
    }
}
