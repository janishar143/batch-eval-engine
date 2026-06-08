package com.batch.eval.chunk;

import com.batch.eval.model.PromptBatch;
import com.batch.eval.model.PromptItem;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ChunkerTest {
    @Test
    void chunksPromptsEvenly() {
        List<PromptItem> prompts = IntStream.range(0, 10)
                .mapToObj(i -> PromptItem.of("p" + i, "prompt " + i))
                .toList();

        List<PromptBatch> batches = new Chunker().chunk(prompts, 3);

        assertEquals(4, batches.size());
        assertEquals(3, batches.get(0).size());
        assertEquals(1, batches.get(3).size());
        assertEquals(0, batches.get(0).batchIndex());
        assertEquals(3, batches.get(3).batchIndex());
    }
}
