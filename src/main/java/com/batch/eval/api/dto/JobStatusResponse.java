package com.batch.eval.api.dto;

import com.batch.eval.job.JobState;
import com.batch.eval.job.RowError;

import java.time.Instant;
import java.util.List;

public record JobStatusResponse(
        String jobId,
        JobState status,
        String sourceFile,
        int totalPrompts,
        int completedCount,
        int successCount,
        int failureCount,
        double progressPercent,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt,
        String failureReason,
        List<RowError> recentErrors
) {}
