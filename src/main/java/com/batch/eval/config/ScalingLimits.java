package com.batch.eval.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Tunable ceilings that bound heap usage and concurrent scheduling pressure.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ScalingLimits(
        int maxPromptsPerJob,
        int inMemoryPromptCap,
        int executionWaveSize,
        boolean retainRawResponses
) {
    public ScalingLimits {
        if (maxPromptsPerJob <= 0) {
            maxPromptsPerJob = 5_000_000;
        }
        if (inMemoryPromptCap <= 0) {
            inMemoryPromptCap = 10_000;
        }
        if (executionWaveSize <= 0) {
            executionWaveSize = 500;
        }
    }

    public static ScalingLimits defaults() {
        return new ScalingLimits(5_000_000, 10_000, 500, false);
    }
}
