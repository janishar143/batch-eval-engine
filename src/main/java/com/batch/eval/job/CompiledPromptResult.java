package com.batch.eval.job;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Duration;

public record CompiledPromptResult(
        String id,
        String prompt,
        String response,
        Duration latencyMs,
        JsonNode metadata
) {}
