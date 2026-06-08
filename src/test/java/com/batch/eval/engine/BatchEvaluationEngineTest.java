package com.batch.eval.engine;

import com.batch.eval.chunk.Chunker;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.ingestion.InMemoryPromptCatalog;
import com.batch.eval.inference.InferenceClient;
import com.batch.eval.inference.InferenceException;
import com.batch.eval.model.BatchReport;
import com.batch.eval.model.ResultStatus;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchEvaluationEngineTest {
    @TempDir
    Path tempDir;

    @Test
    void runsEndToEndWithMockInferenceClient() throws Exception {
        Path batch = tempDir.resolve(BatchInputFile.NAME);
        Files.writeString(batch, """
                [
                  {"id":"1","prompt":"hello"},
                  {"id":"2","prompt":"world"}
                ]
                """);

        AtomicInteger calls = new AtomicInteger();
        InferenceClient mockClient = prompt -> {
            calls.incrementAndGet();
            if ("2".equals(prompt.id())) {
                throw new InferenceException("rate limited", 429, true);
            }
            return new InferenceClient.InferenceOutcome("answer-" + prompt.id(), new TextNode("raw"));
        };

        var config = TestEngineConfig.create(tempDir);

        try (BatchEvaluationEngine engine = new BatchEvaluationEngine(
                config,
                new PromptFileReader(),
                new Chunker(),
                new ReportAggregator(),
                new WorkerPool(2, 4),
                new AdaptiveBackpressureController(100, 10, 1, 100),
                mockClient,
                Executors.newSingleThreadExecutor()
        )) {
            BatchReport report = engine.run(batch);
            assertEquals(2, report.totalPrompts());
            assertEquals(1, report.summary().successCount());
            assertEquals(1, report.statusCounts().getOrDefault(ResultStatus.RATE_LIMITED, 0L));
            assertTrue(calls.get() >= 2);
        }
    }

    @Test
    void waveExecutionAggregatesMetricsWithoutRetainingAllResults() throws Exception {
        InferenceClient mockClient = prompt ->
                new InferenceClient.InferenceOutcome("ok", new TextNode("raw"));
        var config = TestEngineConfig.create(tempDir);

        try (BatchEvaluationEngine engine = new BatchEvaluationEngine(
                config,
                new PromptFileReader(),
                new Chunker(),
                new ReportAggregator(),
                new WorkerPool(2, 4),
                new AdaptiveBackpressureController(100, 10, 1, 100),
                mockClient,
                Executors.newSingleThreadExecutor()
        )) {
            var prompts = java.util.stream.IntStream.range(0, 6)
                    .mapToObj(i -> com.batch.eval.model.PromptItem.of("p" + i, "q"))
                    .toList();

            BatchReport report = engine.runAsync(
                    new InMemoryPromptCatalog(prompts),
                    "run-1",
                    (item, result) -> {}
            ).join();

            assertEquals(6, report.totalPrompts());
            assertEquals(6, report.summary().successCount());
            assertTrue(report.results().isEmpty(), "large-scale path should not retain per-row results in heap");
        }
    }
}
