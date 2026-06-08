package com.batch.eval.model;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public record BatchReport(
        String runId,
        Instant startedAt,
        Instant completedAt,
        Duration totalDuration,
        int totalPrompts,
        int chunkCount,
        int workerPoolSize,
        Map<ResultStatus, Long> statusCounts,
        List<EvaluationResult> results,
        ReportSummary summary
) {
    public record ReportSummary(
            long successCount,
            long failureCount,
            double successRate,
            Duration avgLatency,
            Duration p50Latency,
            Duration p95Latency,
            Duration p99Latency,
            long totalRetries,
            long rateLimitEvents
    ) {}
}
