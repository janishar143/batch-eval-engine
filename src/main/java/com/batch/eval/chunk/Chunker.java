package com.batch.eval.chunk;

import com.batch.eval.model.PromptBatch;
import com.batch.eval.model.PromptItem;

import java.util.ArrayList;
import java.util.List;

public final class Chunker {
    public List<PromptBatch> chunk(List<PromptItem> items, int chunkSize) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize must be positive");
        }
        List<PromptBatch> batches = new ArrayList<>();
        for (int i = 0; i < items.size(); i += chunkSize) {
            int end = Math.min(i + chunkSize, items.size());
            batches.add(new PromptBatch(batches.size(), items.subList(i, end)));
        }
        return batches;
    }
}
