package com.batch.eval.ingestion;

import com.batch.eval.config.ScalingLimits;
import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.PromptItem;
import com.batch.eval.model.ResultStatus;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Streaming JSON-array ingestion for {@link BatchInputFile#NAME}.
 * Small jobs stay in-memory; larger jobs spill valid rows to NDJSON to avoid OOM.
 */
public final class BatchFileIngestionService {
    private static final Logger log = LoggerFactory.getLogger(BatchFileIngestionService.class);
    private static final ObjectMapper mapper = JsonSupport.mapper();
    private static final JsonFactory jsonFactory = mapper.getFactory();

    private final PromptValidator validator = new PromptValidator();
    private final ScalingLimits scalingLimits;

    public BatchFileIngestionService() {
        this(ScalingLimits.defaults());
    }

    public BatchFileIngestionService(ScalingLimits scalingLimits) {
        this.scalingLimits = scalingLimits;
    }

    public IngestionOutcome ingest(Path path) throws IOException {
        return ingest(path, null);
    }

    public IngestionOutcome ingest(Path path, Path spillDirectory) throws IOException {
        validatePath(path);

        List<EvaluationResult> invalid = new ArrayList<>();
        List<PromptItem> inMemory = new ArrayList<>();
        Path spillFile = spillDirectory != null
                ? spillDirectory.resolve("prompts.ndjson")
                : null;
        BufferedWriter spillWriter = null;
        int validCount = 0;

        try (JsonParser parser = jsonFactory.createParser(path.toFile())) {
            requireArrayStart(parser);

            int index = 0;
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                index++;
                String rowId = "row-" + index;
                try {
                    JsonNode node = mapper.readTree(parser);
                    PromptItem item = mapper.treeToValue(node, PromptItem.class);
                    rowId = item.id() != null ? item.id() : rowId;

                    var validationError = validator.validate(item);
                    if (validationError.isPresent()) {
                        invalid.add(corruptRow(rowId, index, validationError.get()));
                        continue;
                    }

                    validCount++;
                    if (validCount > scalingLimits.maxPromptsPerJob()) {
                        throw new IOException("Dataset exceeds maxPromptsPerJob="
                                + scalingLimits.maxPromptsPerJob());
                    }

                    if (validCount <= scalingLimits.inMemoryPromptCap()) {
                        inMemory.add(item);
                    } else {
                        if (spillWriter == null) {
                            if (spillFile == null) {
                                spillFile = Files.createTempDirectory("batch-eval-spill-").resolve("prompts.ndjson");
                            }
                            Files.createDirectories(spillFile.getParent());
                            spillWriter = Files.newBufferedWriter(spillFile, StandardCharsets.UTF_8);
                            flushInMemoryToSpill(inMemory, spillWriter);
                            inMemory.clear();
                            log.info("Prompt cap {} exceeded — spilling remaining rows to {}",
                                    scalingLimits.inMemoryPromptCap(), spillFile);
                        }
                        spillWriter.write(mapper.writeValueAsString(item));
                        spillWriter.newLine();
                    }
                } catch (IOException e) {
                    throw e;
                } catch (Exception e) {
                    invalid.add(corruptRow(rowId, index, "Corrupt JSON row: " + e.getMessage()));
                }
            }
        } finally {
            if (spillWriter != null) {
                spillWriter.close();
            }
        }

        PromptCatalog catalog = spillWriter != null
                ? new SpilledPromptCatalog(spillFile, validCount)
                : new InMemoryPromptCatalog(inMemory);

        log.info("Ingested {} valid and {} invalid rows from {} (spilled={})",
                validCount, invalid.size(), BatchInputFile.NAME, catalog.spilled());
        return new IngestionOutcome(catalog, invalid);
    }

    private static void flushInMemoryToSpill(List<PromptItem> inMemory, BufferedWriter spillWriter) throws IOException {
        for (PromptItem item : inMemory) {
            spillWriter.write(mapper.writeValueAsString(item));
            spillWriter.newLine();
        }
    }

    public static Path resolveInWorkspace(Path workspaceRoot) {
        return workspaceRoot.resolve(BatchInputFile.NAME).normalize();
    }

    public static void validatePath(Path path) throws IOException {
        if (!Files.exists(path)) {
            throw new IOException(BatchInputFile.NAME + " not found: " + path.toAbsolutePath());
        }
        String fileName = path.getFileName().toString();
        if (!BatchInputFile.NAME.equals(fileName)) {
            throw new IOException("Only " + BatchInputFile.NAME + " is supported, got: " + fileName);
        }
    }

    private static void requireArrayStart(JsonParser parser) throws IOException {
        if (parser.nextToken() != JsonToken.START_ARRAY) {
            throw new IOException("Expected JSON array in " + BatchInputFile.NAME);
        }
    }

    private static EvaluationResult corruptRow(String rowId, int batchIndex, String message) {
        return EvaluationResult.failure(
                rowId,
                batchIndex,
                ResultStatus.SKIPPED,
                message,
                0,
                Duration.ZERO
        );
    }
}
