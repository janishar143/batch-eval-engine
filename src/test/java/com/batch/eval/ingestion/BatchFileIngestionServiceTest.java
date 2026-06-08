package com.batch.eval.ingestion;

import com.batch.eval.config.ScalingLimits;
import com.batch.eval.model.ResultStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchFileIngestionServiceTest {
    @TempDir
    Path tempDir;

    @Test
    void acceptsOnlySampleBatchJson() throws Exception {
        Path file = tempDir.resolve(BatchInputFile.NAME);
        Files.writeString(file, """
                [
                  {"id":"ok-1","prompt":"valid prompt"},
                  {"id":"","prompt":"missing id"},
                  {"prompt":"missing id field"},
                  {"id":"ok-2","prompt":"another valid"}
                ]
                """);

        IngestionOutcome outcome = new BatchFileIngestionService().ingest(file);

        assertEquals(2, outcome.validCount());
        assertEquals(2, outcome.invalidRows().size());
        assertTrue(outcome.invalidRows().stream().allMatch(r -> r.status() == ResultStatus.SKIPPED));
        assertEquals(4, outcome.totalRows());
        assertTrue(!outcome.catalog().spilled());
    }

    @Test
    void spillsPromptsWhenExceedingInMemoryCap() throws Exception {
        ScalingLimits tight = new ScalingLimits(100_000, 2, 50, false);
        Path file = tempDir.resolve(BatchInputFile.NAME);
        Files.writeString(file, """
                [
                  {"id":"1","prompt":"one"},
                  {"id":"2","prompt":"two"},
                  {"id":"3","prompt":"three"}
                ]
                """);

        IngestionOutcome outcome = new BatchFileIngestionService(tight).ingest(file, tempDir.resolve("job"));

        assertEquals(3, outcome.validCount());
        assertTrue(outcome.catalog().spilled());
    }

    @Test
    void rejectsDatasetAboveMaxPromptsPerJob() throws Exception {
        ScalingLimits tiny = new ScalingLimits(2, 10, 50, false);
        Path file = tempDir.resolve(BatchInputFile.NAME);
        Files.writeString(file, """
                [
                  {"id":"1","prompt":"one"},
                  {"id":"2","prompt":"two"},
                  {"id":"3","prompt":"three"}
                ]
                """);

        assertThrows(IOException.class, () -> new BatchFileIngestionService(tiny).ingest(file));
    }

    @Test
    void rejectsNonSampleBatchFileName() throws Exception {
        Path other = tempDir.resolve("other.json");
        Files.writeString(other, "[{\"id\":\"1\",\"prompt\":\"x\"}]");
        assertThrows(IOException.class, () -> new BatchFileIngestionService().ingest(other));
    }
}
