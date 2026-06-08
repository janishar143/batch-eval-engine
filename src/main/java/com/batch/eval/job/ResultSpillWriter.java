package com.batch.eval.job;

import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.ResultStatus;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Append-only gather layer: streams compiled successes and row errors to disk
 * so multi-million result sets never occupy the heap simultaneously.
 */
public final class ResultSpillWriter implements AutoCloseable {
    private static final ObjectMapper mapper = JsonSupport.mapper();

    private final Path successFile;
    private final Path errorFile;
    private final boolean retainRawResponses;
    private final BufferedWriter successWriter;
    private final BufferedWriter errorWriter;
    private final List<CompiledPromptResult> recentSuccesses;
    private final List<RowError> recentErrors;
    private final int inMemorySampleSize;

    public ResultSpillWriter(Path jobDir, boolean retainRawResponses, int inMemorySampleSize) throws IOException {
        Files.createDirectories(jobDir);
        this.successFile = jobDir.resolve("compiled-success.ndjson");
        this.errorFile = jobDir.resolve("row-errors.ndjson");
        this.retainRawResponses = retainRawResponses;
        this.inMemorySampleSize = inMemorySampleSize;
        this.successWriter = Files.newBufferedWriter(successFile, StandardCharsets.UTF_8);
        this.errorWriter = Files.newBufferedWriter(errorFile, StandardCharsets.UTF_8);
        this.recentSuccesses = new ArrayList<>();
        this.recentErrors = new ArrayList<>();
    }

    public synchronized void appendSuccess(EvaluationResult result, String sourcePrompt) throws IOException {
        CompiledPromptResult compiled = new CompiledPromptResult(
                result.promptId(),
                sourcePrompt,
                result.responseText(),
                result.latency(),
                retainRawResponses ? result.rawResponse() : null
        );
        successWriter.write(mapper.writeValueAsString(compiled));
        successWriter.newLine();
        if (recentSuccesses.size() < inMemorySampleSize) {
            recentSuccesses.add(compiled);
        }
    }

    public synchronized void appendError(EvaluationResult result) throws IOException {
        RowError error = new RowError(
                result.promptId(),
                result.status(),
                result.errorMessage(),
                result.attemptCount()
        );
        errorWriter.write(mapper.writeValueAsString(error));
        errorWriter.newLine();
        if (recentErrors.size() < inMemorySampleSize) {
            recentErrors.add(error);
        }
    }

    public synchronized void append(EvaluationResult result, String sourcePrompt) throws IOException {
        if (result.status() == ResultStatus.SUCCESS) {
            appendSuccess(result, sourcePrompt);
        } else {
            appendError(result);
        }
    }

    public Path successFile() {
        return successFile;
    }

    public Path errorFile() {
        return errorFile;
    }

    public List<CompiledPromptResult> recentSuccesses() {
        return List.copyOf(recentSuccesses);
    }

    public List<RowError> recentErrors() {
        return List.copyOf(recentErrors);
    }

    public static List<CompiledPromptResult> readAllSuccesses(Path file) throws IOException {
        if (!Files.exists(file)) {
            return List.of();
        }
        List<CompiledPromptResult> results = new ArrayList<>();
        for (String line : Files.readAllLines(file)) {
            if (!line.isBlank()) {
                results.add(mapper.readValue(line, CompiledPromptResult.class));
            }
        }
        return results;
    }

    public static List<RowError> readAllErrors(Path file) throws IOException {
        if (!Files.exists(file)) {
            return List.of();
        }
        List<RowError> results = new ArrayList<>();
        for (String line : Files.readAllLines(file)) {
            if (!line.isBlank()) {
                results.add(mapper.readValue(line, RowError.class));
            }
        }
        return results;
    }

    @Override
    public void close() throws IOException {
        successWriter.close();
        errorWriter.close();
    }
}
