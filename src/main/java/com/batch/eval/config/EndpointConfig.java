package com.batch.eval.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EndpointConfig(
        String url,
        String apiKeyEnv,
        String model,
        int maxTokens,
        double temperature
) {}
