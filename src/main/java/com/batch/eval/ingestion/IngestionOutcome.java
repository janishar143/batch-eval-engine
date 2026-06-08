package com.batch.eval.ingestion;

import com.batch.eval.model.EvaluationResult;

import java.util.List;

public record IngestionOutcome(
        PromptCatalog catalog,
        List<EvaluationResult> invalidRows
) {
    public int totalRows() {
        return catalog.size() + invalidRows.size();
    }

    public int validCount() {
        return catalog.size();
    }
}
