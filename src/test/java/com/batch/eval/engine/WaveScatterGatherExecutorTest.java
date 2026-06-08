package com.batch.eval.engine;

import com.batch.eval.config.ScalingLimits;
import com.batch.eval.ingestion.InMemoryPromptCatalog;
import com.batch.eval.model.PromptItem;
import com.batch.eval.model.ResultStatus;
import com.batch.eval.support.TestEngineConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WaveScatterGatherExecutorTest {
    @TempDir
    Path tempDir;

    @Test
    void processesAllWavesWithoutMaterializingEntireFutureList() {
        ScalingLimits scaling = new ScalingLimits(100_000, 10_000, 2, false);
        var config = TestEngineConfig.create(tempDir, scaling);

        try (WorkerPool pool = new WorkerPool(2, 4)) {
            AtomicInteger invoked = new AtomicInteger();
            WaveScatterGatherExecutor executor = new WaveScatterGatherExecutor(
                    pool,
                    config,
                    (item, batchIndex) -> {
                        invoked.incrementAndGet();
                        return com.batch.eval.model.EvaluationResult.success(
                                item.id(), batchIndex, "ok", 1, Duration.ofMillis(1), null);
                    }
            );

            var prompts = java.util.stream.IntStream.range(0, 5)
                    .mapToObj(i -> PromptItem.of("p" + i, "prompt"))
                    .toList();

            ExecutionMetrics metrics = executor.execute(
                    new InMemoryPromptCatalog(prompts),
                    (item, result) -> {}
            );

            assertEquals(5, metrics.processed());
            assertEquals(5, invoked.get());
            assertEquals(5L, metrics.statusCounts().get(ResultStatus.SUCCESS));
        }
    }
}
