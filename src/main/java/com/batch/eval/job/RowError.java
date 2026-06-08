package com.batch.eval.job;

import com.batch.eval.model.ResultStatus;

public record RowError(
        String promptId,
        ResultStatus status,
        String message,
        int attemptCount
) {}
