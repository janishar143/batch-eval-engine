package com.batch.eval.integration;

import com.batch.eval.api.JobApiHandler;
import com.batch.eval.chunk.Chunker;
import com.batch.eval.config.ScalingLimits;
import com.batch.eval.engine.BatchEvaluationEngine;
import com.batch.eval.engine.WorkerPool;
import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.inference.InferenceClient;
import com.batch.eval.inference.InferenceException;
import com.batch.eval.job.JobService;
import com.batch.eval.job.JobState;
import com.batch.eval.job.JobStore;
import com.batch.eval.model.ResultStatus;
import com.batch.eval.ratelimit.AdaptiveBackpressureController;
import com.batch.eval.reader.PromptFileReader;
import com.batch.eval.report.ReportAggregator;
import com.batch.eval.support.TestEngineConfig;
import com.fasterxml.jackson.databind.node.TextNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end integration: ingest JSON batch, scatter with backpressure, gather to disk, serve via HTTP.
 */
class BatchEvalIntegrationTest {
    @TempDir
    Path workspace;

    private HttpServer server;
    private JobService jobService;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(workspace.resolve(BatchInputFile.NAME), """
                [
                  {"id":"ok","prompt":"valid"},
                  {"id":"","prompt":"bad-id"},
                  {"id":"rl","prompt":"rate-limit"},
                  {"id":"500","prompt":"server-error"}
                ]
                """);

        ScalingLimits scaling = new ScalingLimits(10_000, 100, 2, false);
        var config = TestEngineConfig.create(workspace.resolve("out"), scaling);

        AtomicInteger calls = new AtomicInteger();
        InferenceClient mock = prompt -> {
            calls.incrementAndGet();
            return switch (prompt.id()) {
                case "rl" -> throw new InferenceException("429", 429, true);
                case "500" -> throw new InferenceException("500", 500, true);
                default -> new InferenceClient.InferenceOutcome("answer-" + prompt.id(), new TextNode("raw"));
            };
        };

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

        jobService = new JobService(
                config,
                new JobStore(),
                new BatchFileIngestionService(scaling),
                engine,
                Executors.newCachedThreadPool(),
                workspace.resolve("jobs")
        );

        server = HttpServer.create(new InetSocketAddress(0), 0);
        port = server.getAddress().getPort();
        server.createContext("/", new JobApiHandler(jobService, workspace));
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
        jobService.close();
    }

    @Test
    void fullPipelineHandlesCorruptRowsPartialFailuresAndGather() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> submit = client.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/jobs"))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        String jobId = com.batch.eval.util.JsonSupport.mapper()
                .readTree(submit.body()).get("jobId").asText();

        awaitDone(jobId);

        var job = jobService.requireJob(jobId);
        assertEquals(JobState.COMPLETED, job.state());
        assertEquals(4, job.totalPrompts());
        assertTrue(job.failureCount() >= 2);
        assertTrue(job.loadAllErrors().stream().anyMatch(e -> e.status() == ResultStatus.SKIPPED));
        assertTrue(job.loadCompiledSuccesses().stream().anyMatch(r -> r.id().equals("ok")));
    }

    private void awaitDone(String jobId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            JobState state = jobService.requireJob(jobId).state();
            if (state == JobState.COMPLETED || state == JobState.FAILED) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("timeout");
    }
}
