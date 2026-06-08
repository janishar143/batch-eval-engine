package com.batch.eval.reader;

import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.IngestionOutcome;
import com.batch.eval.model.PromptItem;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads the workspace batch file {@code sample_batch.json} (JSON array only).
 */
public final class PromptFileReader {
    private final BatchFileIngestionService ingestionService = new BatchFileIngestionService();

    public List<PromptItem> read(Path path) throws IOException {
        IngestionOutcome outcome = ingestionService.ingest(path);
        if (outcome.catalog().spilled()) {
            List<PromptItem> all = new ArrayList<>();
            outcome.catalog().forEachWave(1_000, all::addAll);
            return all;
        }
        return outcome.catalog().materialized();
    }
}
