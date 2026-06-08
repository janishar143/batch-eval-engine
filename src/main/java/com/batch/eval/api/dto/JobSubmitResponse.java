package com.batch.eval.api.dto;

import com.batch.eval.job.JobState;

public record JobSubmitResponse(
        String jobId,
        JobState status,
        int totalPrompts,
        String message
) {}
