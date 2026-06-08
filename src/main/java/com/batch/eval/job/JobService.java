package com.batch.eval.job;

import com.batch.eval.config.EngineConfig;
import com.batch.eval.engine.BatchEvaluationEngine;
import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.IngestionOutcome;
import com.batch.eval.ingestion.PromptCatalog;
import com.batch.eval.model.BatchReport;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.PromptItem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Accepts batch file ingestion, returns JobId immediately, and executes unblocked in background.
 */
public final class JobService implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JobService.class);

    private final EngineConfig config;
    private final JobStore jobStore;
    private final BatchFileIngestionService ingestionService;
    private final BatchEvaluationEngine engine;
    private final ExecutorService backgroundExecutor;
    private final Path jobsRoot;

    public JobService(EngineConfig config) {
        this.config = config;
        this.jobStore = new JobStore();
        this.ingestionService = new BatchFileIngestionService(config.scaling());
        this.engine = new BatchEvaluationEngine(config);
        this.backgroundExecutor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "job-dispatcher");
            t.setDaemon(true);
            return t;
        });
        this.jobsRoot = Path.of(config.outputDir(), "jobs");
    }

    JobService(
            EngineConfig config,
            JobStore jobStore,
            BatchFileIngestionService ingestionService,
            BatchEvaluationEngine engine,
            ExecutorService backgroundExecutor,
            Path jobsRoot
    ) {
        this.config = config;
        this.jobStore = jobStore;
        this.ingestionService = ingestionService;
        this.engine = engine;
        this.backgroundExecutor = backgroundExecutor;
        this.jobsRoot = jobsRoot;
    }

    public String submitBatch(Path inputFile) throws Exception {
        String jobId = UUID.randomUUID().toString();
        Path jobDir = jobsRoot.resolve(jobId);
        Files.createDirectories(jobDir);

        IngestionOutcome outcome = ingestionService.ingest(inputFile, jobDir);
        ResultSpillWriter spillWriter = new ResultSpillWriter(
                jobDir,
                config.scaling().retainRawResponses(),
                100
        );
        JobRecord job = new JobRecord(jobId, inputFile.toString(), outcome.totalRows(), spillWriter);
        jobStore.put(job);

        for (EvaluationResult invalid : outcome.invalidRows()) {
            job.recordPreValidationFailure(invalid);
        }

        Map<String, String> promptTextById = buildPromptIndex(outcome.catalog());

        backgroundExecutor.execute(() -> runJob(job, outcome.catalog(), promptTextById));
        log.info("Accepted job {} for {} rows ({} valid, {} pre-validation failures, spilled={})",
                jobId,
                outcome.totalRows(),
                outcome.validCount(),
                outcome.invalidRows().size(),
                outcome.catalog().spilled());
        return jobId;
    }

    public JobRecord requireJob(String jobId) {
        return jobStore.find(jobId).orElseThrow(() -> new JobNotFoundException(jobId));
    }

    private static Map<String, String> buildPromptIndex(PromptCatalog catalog) {
        if (catalog.spilled()) {
            return Map.of();
        }
        Map<String, String> index = new HashMap<>();
        for (PromptItem item : catalog.materialized()) {
            index.put(item.id(), item.prompt());
        }
        return index;
    }

    private void runJob(JobRecord job, PromptCatalog catalog, Map<String, String> promptTextById) {
        job.markRunning();
        try {
            CompletableFuture<BatchReport> future = engine.runAsync(
                    catalog,
                    job.jobId(),
                    (item, result) -> {
                        try {
                            String prompt = promptTextById.getOrDefault(item.id(), item.prompt());
                            job.recordResult(result, prompt);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
            );
            BatchReport report = future.join();
            job.markCompleted(report);
            log.info("Job {} completed: {}/{} succeeded",
                    job.jobId(), report.summary().successCount(), report.totalPrompts());
        } catch (Exception e) {
            log.error("Job {} failed", job.jobId(), e);
            job.markFailed(e.getMessage());
        } finally {
            try {
                job.closeSpill();
            } catch (Exception e) {
                log.warn("Failed closing spill for job {}", job.jobId(), e);
            }
        }
    }

    @Override
    public void close() {
        backgroundExecutor.shutdown();
        engine.close();
    }
}
