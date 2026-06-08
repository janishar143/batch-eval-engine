package com.batch.eval.model;

import java.util.List;

public record PromptBatch(int batchIndex, List<PromptItem> items) {
    public PromptBatch {
        items = List.copyOf(items);
    }

    public int size() {
        return items.size();
    }
}
