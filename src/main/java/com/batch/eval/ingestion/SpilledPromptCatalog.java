package com.batch.eval.ingestion;

import com.batch.eval.model.PromptItem;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Prompt rows persisted as NDJSON so multi-million item jobs avoid retaining the full input on-heap.
 */
public final class SpilledPromptCatalog implements PromptCatalog {
    private static final ObjectMapper mapper = JsonSupport.mapper();

    private final Path spillFile;
    private final int count;

    public SpilledPromptCatalog(Path spillFile, int count) {
        this.spillFile = spillFile;
        this.count = count;
    }

    public Path spillFile() {
        return spillFile;
    }

    @Override
    public int size() {
        return count;
    }

    @Override
    public boolean spilled() {
        return true;
    }

    @Override
    public void forEachWave(int waveSize, Consumer<List<PromptItem>> consumer) {
        try (BufferedReader reader = Files.newBufferedReader(spillFile, StandardCharsets.UTF_8)) {
            List<PromptItem> wave = new ArrayList<>(waveSize);
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                wave.add(mapper.readValue(line, PromptItem.class));
                if (wave.size() >= waveSize) {
                    consumer.accept(List.copyOf(wave));
                    wave.clear();
                }
            }
            if (!wave.isEmpty()) {
                consumer.accept(List.copyOf(wave));
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed reading spilled prompts from " + spillFile, e);
        }
    }

    @Override
    public List<PromptItem> materialized() {
        throw new UnsupportedOperationException("Spilled catalog cannot be fully materialized");
    }
}
