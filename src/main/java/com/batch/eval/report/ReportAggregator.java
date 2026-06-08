package com.batch.eval.report;

import com.batch.eval.engine.ExecutionMetrics;
import com.batch.eval.model.BatchReport;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public final class ReportAggregator {

    public BatchReport aggregate(
            String runId,
            Instant startedAt,
            Instant completedAt,
            int totalPrompts,
            int chunkCount,
            int workerPoolSize,
            List<EvaluationResult> results,
            long rateLimitEvents
    ) {
        Duration totalDuration = Duration.between(startedAt, completedAt);

        Map<ResultStatus, Long> statusCounts = results.stream()
                .collect(Collectors.groupingBy(EvaluationResult::status, () -> new EnumMap<>(ResultStatus.class), Collectors.counting()));

        long successCount = statusCounts.getOrDefault(ResultStatus.SUCCESS, 0L);

        List<Duration> latencies = results.stream()
                .filter(r -> r.latency() != null)
                .map(EvaluationResult::latency)
                .sorted(Comparator.comparingLong(Duration::toNanos))
                .toList();

        long totalRetries = results.stream()
                .mapToLong(r -> Math.max(0, r.attemptCount() - 1))
                .sum();

        return buildReport(
                runId, startedAt, completedAt, totalDuration, totalPrompts, chunkCount, workerPoolSize,
                statusCounts, successCount, latencies, totalRetries, rateLimitEvents, List.copyOf(results)
        );
    }

    public BatchReport aggregateFromMetrics(
            String runId,
            Instant startedAt,
            Instant completedAt,
            int totalPrompts,
            int chunkCount,
            int workerPoolSize,
            ExecutionMetrics metrics,
            long rateLimitEvents
    ) {
        Duration totalDuration = Duration.between(startedAt, completedAt);
        Map<ResultStatus, Long> statusCounts = metrics.statusCounts();
        long successCount = statusCounts.getOrDefault(ResultStatus.SUCCESS, 0L);
        List<Duration> latencies = metrics.latencySample().stream()
                .sorted(Comparator.comparingLong(Duration::toNanos))
                .toList();

        return buildReport(
                runId, startedAt, completedAt, totalDuration, totalPrompts, chunkCount, workerPoolSize,
                statusCounts, successCount, latencies, metrics.totalRetries(), rateLimitEvents, List.of()
        );
    }

    private BatchReport buildReport(
            String runId,
            Instant startedAt,
            Instant completedAt,
            Duration totalDuration,
            int totalPrompts,
            int chunkCount,
            int workerPoolSize,
            Map<ResultStatus, Long> statusCounts,
            long successCount,
            List<Duration> latencies,
            long totalRetries,
            long rateLimitEvents,
            List<EvaluationResult> results
    ) {
        long failureCount = totalPrompts - successCount;
        BatchReport.ReportSummary summary = new BatchReport.ReportSummary(
                successCount,
                failureCount,
                totalPrompts == 0 ? 0.0 : (double) successCount / totalPrompts,
                average(latencies),
                percentile(latencies, 0.50),
                percentile(latencies, 0.95),
                percentile(latencies, 0.99),
                totalRetries,
                rateLimitEvents
        );

        return new BatchReport(
                runId,
                startedAt,
                completedAt,
                totalDuration,
                totalPrompts,
                chunkCount,
                workerPoolSize,
                statusCounts,
                results,
                summary
        );
    }

    private static Duration average(List<Duration> latencies) {
        if (latencies.isEmpty()) {
            return Duration.ZERO;
        }
        long avgNanos = (long) latencies.stream().mapToLong(Duration::toNanos).average().orElse(0);
        return Duration.ofNanos(avgNanos);
    }

    private static Duration percentile(List<Duration> latencies, double quantile) {
        if (latencies.isEmpty()) {
            return Duration.ZERO;
        }
        List<Duration> sorted = latencies.stream()
                .sorted(Comparator.comparingLong(Duration::toNanos))
                .toList();
        int index = (int) Math.ceil(quantile * sorted.size()) - 1;
        index = Math.max(0, Math.min(sorted.size() - 1, index));
        return sorted.get(index);
    }
}
