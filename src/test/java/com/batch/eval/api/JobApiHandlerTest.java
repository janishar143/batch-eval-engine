package com.batch.eval.api;

import com.batch.eval.chunk.Chunker;
import com.batch.eval.engine.BatchEvaluationEngine;
import com.batch.eval.engine.WorkerPool;
import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.inference.InferenceClient;
import com.batch.eval.job.JobService;
import com.batch.eval.job.JobState;
import com.batch.eval.job.JobStore;
import com.batch.eval.ratelimit.AdaptiveBackpressureController;
import com.batch.eval.reader.PromptFileReader;
import com.batch.eval.report.ReportAggregator;
import com.batch.eval.support.TestEngineConfig;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.JsonNode;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobApiHandlerTest {
    @TempDir
    Path workspace;

    private HttpServer server;
    private JobService jobService;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(workspace.resolve(BatchInputFile.NAME),
                "[{\"id\":\"1\",\"prompt\":\"hello\"}]");

        var config = TestEngineConfig.create(workspace.resolve("out"));

        InferenceClient mock = prompt ->
                new InferenceClient.InferenceOutcome("answer", new TextNode("raw"));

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
                new BatchFileIngestionService(config.scaling()),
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
    void submitStatusAndDownloadFlow() throws Exception {
        HttpClient client = HttpClient.newHttpClient();

        HttpResponse<String> submitResp = client.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/jobs"))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(202, submitResp.statusCode());
        JsonNode submitJson = JsonSupport.mapper().readTree(submitResp.body());
        String jobId = submitJson.get("jobId").asText();
        assertEquals("ACCEPTED", submitJson.get("status").asText());

        awaitJobDone(jobId);

        HttpResponse<String> statusResp = client.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/job/" + jobId + "/status"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, statusResp.statusCode());
        assertEquals("COMPLETED", JsonSupport.mapper().readTree(statusResp.body()).get("status").asText());

        HttpResponse<String> downloadResp = client.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/job/" + jobId + "/download"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, downloadResp.statusCode());
        JsonNode download = JsonSupport.mapper().readTree(downloadResp.body());
        assertEquals(1, download.get("compiledCount").asInt());
        assertTrue(download.get("results").isArray());
    }

    @Test
    void returns404ForUnknownJob() throws Exception {
        HttpResponse<String> resp = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/job/missing/status"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(404, resp.statusCode());
    }

    private void awaitJobDone(String jobId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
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
