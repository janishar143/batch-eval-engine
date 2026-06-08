package com.batch.eval.job;

import com.batch.eval.model.BatchReport;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public final class JobRecord {
    private final String jobId;
    private final String sourceFile;
    private final int totalPrompts;
    private final AtomicReference<JobState> state = new AtomicReference<>(JobState.ACCEPTED);
    private final AtomicInteger completedCount = new AtomicInteger();
    private final AtomicInteger successCount = new AtomicInteger();
    private final AtomicInteger failureCount = new AtomicInteger();
    private final ResultSpillWriter spillWriter;
    private final Instant createdAt = Instant.now();
    private volatile Instant startedAt;
    private volatile Instant completedAt;
    private volatile String failureReason;
    private volatile BatchReport report;

    public JobRecord(String jobId, String sourceFile, int totalPrompts, ResultSpillWriter spillWriter) {
        this.jobId = jobId;
        this.sourceFile = sourceFile;
        this.totalPrompts = totalPrompts;
        this.spillWriter = spillWriter;
    }

    public String jobId() {
        return jobId;
    }

    public String sourceFile() {
        return sourceFile;
    }

    public int totalPrompts() {
        return totalPrompts;
    }

    public JobState state() {
        return state.get();
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant startedAt() {
        return startedAt;
    }

    public Instant completedAt() {
        return completedAt;
    }

    public int completedCount() {
        return completedCount.get();
    }

    public int successCount() {
        return successCount.get();
    }

    public int failureCount() {
        return failureCount.get();
    }

    public String failureReason() {
        return failureReason;
    }

    public BatchReport report() {
        return report;
    }

    public Path successSpillFile() {
        return spillWriter.successFile();
    }

    public Path errorSpillFile() {
        return spillWriter.errorFile();
    }

    public List<RowError> recentErrors() {
        return spillWriter.recentErrors();
    }

    public void markRunning() {
        state.set(JobState.RUNNING);
        startedAt = Instant.now();
    }

    public void markCompleted(BatchReport report) {
        this.report = report;
        state.set(JobState.COMPLETED);
        completedAt = Instant.now();
    }

    public void markFailed(String reason) {
        failureReason = reason;
        state.set(JobState.FAILED);
        completedAt = Instant.now();
    }

    public void recordResult(EvaluationResult result, String sourcePrompt) throws IOException {
        completedCount.incrementAndGet();
        if (result.status() == ResultStatus.SUCCESS) {
            successCount.incrementAndGet();
            spillWriter.appendSuccess(result, sourcePrompt);
        } else {
            failureCount.incrementAndGet();
            spillWriter.appendError(result);
        }
    }

    public void recordPreValidationFailure(EvaluationResult result) throws IOException {
        recordResult(result, null);
    }

    public double progressFraction() {
        if (totalPrompts == 0) {
            return 1.0;
        }
        return (double) completedCount.get() / totalPrompts;
    }

    public List<CompiledPromptResult> loadCompiledSuccesses() throws IOException {
        return ResultSpillWriter.readAllSuccesses(spillWriter.successFile());
    }

    public List<RowError> loadAllErrors() throws IOException {
        return ResultSpillWriter.readAllErrors(spillWriter.errorFile());
    }

    public void closeSpill() throws IOException {
        spillWriter.close();
    }
}
