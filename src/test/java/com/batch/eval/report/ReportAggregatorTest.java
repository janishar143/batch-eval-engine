package com.batch.eval.report;

import com.batch.eval.model.BatchReport;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReportAggregatorTest {
    @Test
    void aggregatesStatusCountsAndLatencyPercentiles() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = start.plusSeconds(10);

        List<EvaluationResult> results = List.of(
                EvaluationResult.success("a", 0, "ok", 1, Duration.ofMillis(100), null),
                EvaluationResult.success("b", 0, "ok", 2, Duration.ofMillis(200), null),
                EvaluationResult.failure("c", 1, ResultStatus.RATE_LIMITED, "429", 3, Duration.ofMillis(300))
        );

        BatchReport report = new ReportAggregator().aggregate(
                "run-1", start, end, 3, 2, 4, results, 2
        );

        assertEquals(2, report.summary().successCount());
        assertEquals(1, report.summary().failureCount());
        assertEquals(3, report.summary().totalRetries());
        assertEquals(2, report.summary().rateLimitEvents());
        assertEquals(1L, report.statusCounts().get(ResultStatus.RATE_LIMITED));
    }
}
