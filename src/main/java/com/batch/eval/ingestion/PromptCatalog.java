package com.batch.eval.ingestion;

import com.batch.eval.model.PromptItem;

import java.util.List;
import java.util.function.Consumer;

/**
 * Bounded-memory view over ingested prompts — either in-heap or spilled to workspace disk.
 */
public interface PromptCatalog {
    int size();

    boolean spilled();

    /**
     * Invokes the consumer once per wave without materializing the full dataset in heap.
     */
    void forEachWave(int waveSize, Consumer<List<PromptItem>> consumer);

    /** In-memory catalog only; throws if spilled. */
    List<PromptItem> materialized();
}
