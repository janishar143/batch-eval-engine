package com.batch.eval.tools;

import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.model.PromptItem;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Generates sample_batch.json with 1000 prompt items for throughput testing.
 */
public final class SampleBatchGenerator {
    private SampleBatchGenerator() {}

    public static void generate(Path output, int count) throws Exception {
        List<PromptItem> items = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            ObjectNode metadata = JsonNodeFactory.instance.objectNode();
            metadata.put("index", i);
            metadata.put("suite", "throughput");
            items.add(new PromptItem(
                    String.format("prompt-%04d", i),
                    "Summarize batch throughput test item " + i + " in one sentence.",
                    metadata
            ));
        }
        JsonSupport.mapper().writerWithDefaultPrettyPrinter().writeValue(output.toFile(), items);
    }

    public static void main(String[] args) throws Exception {
        Path out = args.length > 0 ? Path.of(args[0]) : Path.of(BatchInputFile.NAME);
        int count = args.length > 1 ? Integer.parseInt(args[1]) : 1000;
        generate(out, count);
        System.out.println("Generated " + count + " prompts at " + out.toAbsolutePath());
    }
}
