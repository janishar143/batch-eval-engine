package com.batch.eval.engine;

import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * O(1)-per-wave aggregate statistics — result rows are not retained after each wave completes.
 */
public final class ExecutionMetrics {
    private final Map<ResultStatus, Long> statusCounts = new EnumMap<>(ResultStatus.class);
    private final List<Duration> latencySample = new ArrayList<>();
    private final int maxLatencySampleSize;
    private long totalRetries;
    private int processed;

    public ExecutionMetrics(int maxLatencySampleSize) {
        this.maxLatencySampleSize = maxLatencySampleSize;
    }

    public synchronized void record(EvaluationResult result) {
        processed++;
        statusCounts.merge(result.status(), 1L, Long::sum);
        totalRetries += Math.max(0, result.attemptCount() - 1);
        if (result.latency() != null) {
            if (latencySample.size() < maxLatencySampleSize) {
                latencySample.add(result.latency());
            } else {
                int slot = processed % maxLatencySampleSize;
                latencySample.set(slot, result.latency());
            }
        }
    }

    public int processed() {
        return processed;
    }

    public Map<ResultStatus, Long> statusCounts() {
        return Map.copyOf(statusCounts);
    }

    public long totalRetries() {
        return totalRetries;
    }

    public List<Duration> latencySample() {
        return List.copyOf(latencySample);
    }
}
