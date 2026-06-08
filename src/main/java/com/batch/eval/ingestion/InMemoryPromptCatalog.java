package com.batch.eval.ingestion;

import com.batch.eval.model.PromptItem;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

public final class InMemoryPromptCatalog implements PromptCatalog {
    private final List<PromptItem> prompts;

    public InMemoryPromptCatalog(List<PromptItem> prompts) {
        this.prompts = List.copyOf(prompts);
    }

    @Override
    public int size() {
        return prompts.size();
    }

    @Override
    public boolean spilled() {
        return false;
    }

    @Override
    public void forEachWave(int waveSize, Consumer<List<PromptItem>> consumer) {
        for (int i = 0; i < prompts.size(); i += waveSize) {
            int end = Math.min(i + waveSize, prompts.size());
            consumer.accept(prompts.subList(i, end));
        }
    }

    @Override
    public List<PromptItem> materialized() {
        return prompts;
    }
}
