package com.batch.eval.job;

import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ResultSpillWriterTest {
    @TempDir
    Path tempDir;

    @Test
    void spillsAndReloadsCompiledResults() throws Exception {
        try (ResultSpillWriter writer = new ResultSpillWriter(tempDir, false, 10)) {
            writer.appendSuccess(
                    EvaluationResult.success("a", 0, "resp-a", 1, Duration.ofMillis(10), null),
                    "prompt-a"
            );
            writer.appendError(
                    EvaluationResult.failure("b", 0, ResultStatus.FAILURE, "boom", 2, Duration.ofMillis(5))
            );
        }

        List<CompiledPromptResult> successes = ResultSpillWriter.readAllSuccesses(tempDir.resolve("compiled-success.ndjson"));
        List<RowError> errors = ResultSpillWriter.readAllErrors(tempDir.resolve("row-errors.ndjson"));

        assertEquals(1, successes.size());
        assertEquals("resp-a", successes.get(0).response());
        assertEquals(1, errors.size());
        assertEquals(ResultStatus.FAILURE, errors.get(0).status());
    }
}
