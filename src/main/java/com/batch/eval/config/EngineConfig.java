package com.batch.eval.config;

import com.batch.eval.ingestion.BatchInputFile;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EngineConfig(
        String outputDir,
        int chunkSize,
        int workerPoolSize,
        int maxInFlightRequests,
        double requestsPerSecond,
        int burstCapacity,
        int maxRetries,
        long initialBackoffMs,
        long maxBackoffMs,
        int requestTimeoutSeconds,
        EndpointConfig endpoint,
        ServerConfig server,
        ScalingLimits scaling
) {
    public EngineConfig {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize must be positive");
        }
        if (workerPoolSize <= 0) {
            throw new IllegalArgumentException("workerPoolSize must be positive");
        }
        if (maxInFlightRequests <= 0) {
            throw new IllegalArgumentException("maxInFlightRequests must be positive");
        }
        if (requestsPerSecond <= 0) {
            throw new IllegalArgumentException("requestsPerSecond must be positive");
        }
        if (server == null) {
            server = new ServerConfig(8080);
        }
        if (scaling == null) {
            scaling = ScalingLimits.defaults();
        }
    }

    /** Fixed workspace batch input file. */
    public String batchInputFile() {
        return BatchInputFile.NAME;
    }
}
