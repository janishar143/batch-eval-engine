package com.batch.eval.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;

public record EvaluationResult(
        String promptId,
        int batchIndex,
        ResultStatus status,
        String responseText,
        String errorMessage,
        int attemptCount,
        Duration latency,
        Instant completedAt,
        JsonNode rawResponse
) {
    public static EvaluationResult success(
            String promptId,
            int batchIndex,
            String responseText,
            int attemptCount,
            Duration latency,
            JsonNode rawResponse
    ) {
        return new EvaluationResult(
                promptId,
                batchIndex,
                ResultStatus.SUCCESS,
                responseText,
                null,
                attemptCount,
                latency,
                Instant.now(),
                rawResponse
        );
    }

    public static EvaluationResult failure(
            String promptId,
            int batchIndex,
            ResultStatus status,
            String errorMessage,
            int attemptCount,
            Duration latency
    ) {
        return new EvaluationResult(
                promptId,
                batchIndex,
                status,
                null,
                errorMessage,
                attemptCount,
                latency,
                Instant.now(),
                null
        );
    }
}
