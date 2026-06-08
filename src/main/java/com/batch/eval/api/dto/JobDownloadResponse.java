package com.batch.eval.api.dto;

import com.batch.eval.job.CompiledPromptResult;
import com.batch.eval.job.JobState;
import com.batch.eval.job.RowError;

import java.util.List;

public record JobDownloadResponse(
        String jobId,
        JobState status,
        int totalPrompts,
        int compiledCount,
        List<CompiledPromptResult> results,
        List<RowError> errors
) {}
