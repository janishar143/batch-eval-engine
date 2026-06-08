package com.batch.eval;

import com.batch.eval.api.HttpApiServer;
import com.batch.eval.config.EngineConfig;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.job.JobService;
import com.batch.eval.tools.SampleBatchGenerator;
import com.batch.eval.util.JsonSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public final class BatchEvalApplication {
    private static final Logger log = LoggerFactory.getLogger(BatchEvalApplication.class);

    public static void main(String[] args) throws Exception {
        Path configPath = resolveConfigPath(args);
        EngineConfig config = JsonSupport.mapper().readValue(configPath.toFile(), EngineConfig.class);

        ensureSampleBatch();

        log.info("Batch input: {} (JSON array only)", BatchInputFile.NAME);
        log.info("Model: {} (cost-efficient high-throughput configuration)", config.endpoint().model());
        log.info("Workers: {}, maxInFlight={}, rate={} req/s, chunkSize={}",
                config.workerPoolSize(),
                config.maxInFlightRequests(),
                config.requestsPerSecond(),
                config.chunkSize());

        try (JobService jobService = new JobService(config);
             HttpApiServer server = new HttpApiServer(config, jobService)) {
            log.info("Ready. Submit: curl -X POST http://localhost:{}/jobs", config.server().port());
            Thread.currentThread().join();
        }
    }

    private static Path resolveConfigPath(String[] args) {
        for (int i = 0; i < args.length; i++) {
            if ("--config".equals(args[i]) && i + 1 < args.length) {
                return Paths.get(args[i + 1]);
            }
        }
        Path defaultPath = Paths.get("src/main/resources/application.json");
        return Files.exists(defaultPath) ? defaultPath : Paths.get("application.json");
    }

    private static void ensureSampleBatch() throws Exception {
        Path sample = Paths.get(BatchInputFile.NAME);
        if (!Files.exists(sample)) {
            log.info("Generating {} with 1000 prompt items...", BatchInputFile.NAME);
            SampleBatchGenerator.generate(sample, 1000);
        }
    }
}
