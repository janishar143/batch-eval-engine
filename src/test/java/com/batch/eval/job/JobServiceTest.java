package com.batch.eval.job;

import com.batch.eval.chunk.Chunker;
import com.batch.eval.engine.BatchEvaluationEngine;
import com.batch.eval.engine.WorkerPool;
import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.inference.InferenceClient;
import com.batch.eval.ratelimit.AdaptiveBackpressureController;
import com.batch.eval.reader.PromptFileReader;
import com.batch.eval.report.ReportAggregator;
import com.batch.eval.support.TestEngineConfig;
import com.fasterxml.jackson.databind.node.TextNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobServiceTest {
    @TempDir
    Path tempDir;

    @Test
    void returnsJobIdImmediatelyAndCompletesInBackground() throws Exception {
        Path batch = tempDir.resolve(BatchInputFile.NAME);
        Files.writeString(batch, """
                [
                  {"id":"1","prompt":"one"},
                  {"id":"2","prompt":"two"}
                ]
                """);

        var config = TestEngineConfig.create(tempDir.resolve("out"));

        InferenceClient mock = prompt ->
                new InferenceClient.InferenceOutcome("resp-" + prompt.id(), new TextNode("raw"));

        BatchEvaluationEngine engine = new BatchEvaluationEngine(
                config,
                new PromptFileReader(),
                new Chunker(),
                new ReportAggregator(),
                new WorkerPool(2, 4),
                new AdaptiveBackpressureController(100, 10, 1, 100),
                mock,
                Executors.newSingleThreadExecutor()
        );

        try (JobService service = new JobService(
                config,
                new JobStore(),
                new BatchFileIngestionService(config.scaling()),
                engine,
                Executors.newCachedThreadPool(),
                tempDir.resolve("jobs")
        )) {
            long start = System.nanoTime();
            String jobId = service.submitBatch(batch);
            long acceptNanos = System.nanoTime() - start;

            assertNotNull(jobId);
            assertTrue(acceptNanos < 500_000_000L, "submitBatch must return immediately");

            JobRecord accepted = service.requireJob(jobId);
            assertEquals(2, accepted.totalPrompts());

            awaitCompletion(service, jobId, 10_000);
            JobRecord done = service.requireJob(jobId);
            assertEquals(JobState.COMPLETED, done.state());
            assertEquals(2, done.successCount());
            assertEquals(2, done.loadCompiledSuccesses().size());
        }
    }

    private static void awaitCompletion(JobService service, String jobId, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            JobState state = service.requireJob(jobId).state();
            if (state == JobState.COMPLETED || state == JobState.FAILED) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Job did not complete in time");
    }
}
