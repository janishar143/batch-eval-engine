package com.batch.eval.engine;

import com.batch.eval.config.EngineConfig;
import com.batch.eval.ingestion.PromptCatalog;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.PromptItem;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

/**
 * Schedules inference in fixed-size waves so concurrent futures and in-flight tasks
 * remain bounded regardless of total dataset size (e.g. 5,000,000 items).
 */
public final class WaveScatterGatherExecutor {
    private static final int LATENCY_RESERVOIR_SIZE = 2_000;

    private final WorkerPool workerPool;
    private final int executionWaveSize;
    private final BiFunction<PromptItem, Integer, EvaluationResult> evaluator;

    public WaveScatterGatherExecutor(
            WorkerPool workerPool,
            EngineConfig config,
            BiFunction<PromptItem, Integer, EvaluationResult> evaluator
    ) {
        this.workerPool = workerPool;
        this.executionWaveSize = config.scaling().executionWaveSize();
        this.evaluator = evaluator;
    }

    public ExecutionMetrics execute(
            PromptCatalog catalog,
            EvaluationProgressListener progressListener
    ) {
        ExecutionMetrics metrics = new ExecutionMetrics(LATENCY_RESERVOIR_SIZE);
        int[] batchIndex = {0};

        catalog.forEachWave(executionWaveSize, wave -> {
            List<CompletableFuture<EvaluationResult>> futures = new ArrayList<>(wave.size());
            for (PromptItem item : wave) {
                int index = batchIndex[0];
                futures.add(workerPool.submit(() -> {
                    EvaluationResult result = evaluator.apply(item, index);
                    progressListener.onResult(item, result);
                    return result;
                }));
            }
            for (EvaluationResult result : workerPool.awaitAll(futures).join()) {
                metrics.record(result);
            }
            batchIndex[0]++;
        });

        return metrics;
    }
}
