package com.batch.eval.engine;

import com.batch.eval.chunk.Chunker;
import com.batch.eval.config.EngineConfig;
import com.batch.eval.inference.HttpInferenceClient;
import com.batch.eval.inference.InferenceClient;
import com.batch.eval.inference.InferenceException;
import com.batch.eval.ingestion.PromptCatalog;
import com.batch.eval.model.BatchReport;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.PromptItem;
import com.batch.eval.model.ResultStatus;
import com.batch.eval.ratelimit.AdaptiveBackpressureController;
import com.batch.eval.reader.PromptFileReader;
import com.batch.eval.report.ReportAggregator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

public final class BatchEvaluationEngine implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(BatchEvaluationEngine.class);

    private final EngineConfig config;
    private final PromptFileReader promptReader;
    private final Chunker chunker;
    private final ReportAggregator reportAggregator;
    private final WorkerPool workerPool;
    private final AdaptiveBackpressureController backpressure;
    private final InferenceClient inferenceClient;
    private final ExecutorService asyncCoordinator;

    public BatchEvaluationEngine(EngineConfig config) {
        this.config = config;
        this.promptReader = new PromptFileReader();
        this.chunker = new Chunker();
        this.reportAggregator = new ReportAggregator();
        this.workerPool = new WorkerPool(config.workerPoolSize(), config.maxInFlightRequests());
        this.backpressure = new AdaptiveBackpressureController(
                config.requestsPerSecond(),
                config.burstCapacity(),
                Math.max(0.5, config.requestsPerSecond() * 0.1),
                config.requestsPerSecond()
        );
        this.inferenceClient = new HttpInferenceClient(
                config.endpoint(),
                Duration.ofSeconds(config.requestTimeoutSeconds())
        );
        this.asyncCoordinator = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "batch-eval-coordinator");
            t.setDaemon(true);
            return t;
        });
    }

    BatchEvaluationEngine(
            EngineConfig config,
            PromptFileReader promptReader,
            Chunker chunker,
            ReportAggregator reportAggregator,
            WorkerPool workerPool,
            AdaptiveBackpressureController backpressure,
            InferenceClient inferenceClient,
            ExecutorService asyncCoordinator
    ) {
        this.config = config;
        this.promptReader = promptReader;
        this.chunker = chunker;
        this.reportAggregator = reportAggregator;
        this.workerPool = workerPool;
        this.backpressure = backpressure;
        this.inferenceClient = inferenceClient;
        this.asyncCoordinator = asyncCoordinator;
    }

    public BatchReport run(Path promptsPath) throws Exception {
        List<PromptItem> prompts = promptReader.read(promptsPath);
        return runAsync(new com.batch.eval.ingestion.InMemoryPromptCatalog(prompts),
                UUID.randomUUID().toString(), (item, result) -> {}).join();
    }

    public CompletableFuture<BatchReport> runAsync(
            PromptCatalog catalog,
            String runId,
            EvaluationProgressListener progressListener
    ) {
        return CompletableFuture.supplyAsync(
                () -> executeScatterGather(catalog, runId, progressListener),
                asyncCoordinator
        );
    }

    private BatchReport executeScatterGather(
            PromptCatalog catalog,
            String runId,
            EvaluationProgressListener progressListener
    ) {
        Instant startedAt = Instant.now();
        int totalPrompts = catalog.size();
        int chunkCount = (int) Math.ceil((double) totalPrompts / config.chunkSize());

        log.info("Starting scatter-gather run {} for {} prompts (model={}, workers={}, waveSize={}, spilled={})",
                runId,
                totalPrompts,
                config.endpoint().model(),
                config.workerPoolSize(),
                config.scaling().executionWaveSize(),
                catalog.spilled());

        WaveScatterGatherExecutor waveExecutor = new WaveScatterGatherExecutor(
                workerPool,
                config,
                this::evaluateSingle
        );
        ExecutionMetrics metrics = waveExecutor.execute(catalog, progressListener);

        Instant completedAt = Instant.now();
        BatchReport report = reportAggregator.aggregateFromMetrics(
                runId,
                startedAt,
                completedAt,
                totalPrompts,
                chunkCount,
                config.workerPoolSize(),
                metrics,
                backpressure.rateLimitEvents()
        );

        log.info(
                "Run {} complete: {}/{} succeeded in {} (rate limit events={})",
                runId,
                report.summary().successCount(),
                report.totalPrompts(),
                report.totalDuration(),
                backpressure.rateLimitEvents()
        );
        return report;
    }

    private EvaluationResult evaluateSingle(PromptItem item, int batchIndex) {
        int attempt = 0;
        long backoffMs = config.initialBackoffMs();
        Instant start = Instant.now();

        while (attempt < config.maxRetries()) {
            attempt++;
            try {
                backpressure.acquirePermit();
                Instant callStart = Instant.now();
                InferenceClient.InferenceOutcome outcome = inferenceClient.invoke(item);
                Duration latency = Duration.between(callStart, Instant.now());
                backpressure.onSuccess();
                return EvaluationResult.success(
                        item.id(),
                        batchIndex,
                        outcome.text(),
                        attempt,
                        latency,
                        config.scaling().retainRawResponses() ? outcome.rawResponse() : null
                );
            } catch (InferenceException e) {
                if (e.rateLimited()) {
                    backpressure.onRateLimited();
                }
                if (!e.retryable() || attempt >= config.maxRetries()) {
                    ResultStatus status = e.rateLimited() ? ResultStatus.RATE_LIMITED
                            : (e.getCause() instanceof java.net.http.HttpTimeoutException ? ResultStatus.TIMEOUT : ResultStatus.FAILURE);
                    return EvaluationResult.failure(
                            item.id(),
                            batchIndex,
                            status,
                            e.getMessage(),
                            attempt,
                            Duration.between(start, Instant.now())
                    );
                }
                sleepWithJitter(backoffMs);
                backoffMs = Math.min(config.maxBackoffMs(), backoffMs * 2);
            }
        }

        return EvaluationResult.failure(
                item.id(),
                batchIndex,
                ResultStatus.FAILURE,
                "Exhausted retries",
                attempt,
                Duration.between(start, Instant.now())
        );
    }

    private static void sleepWithJitter(long backoffMs) {
        long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1, backoffMs / 4));
        try {
            Thread.sleep(backoffMs + jitter);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        asyncCoordinator.shutdown();
        workerPool.close();
    }
}
