package com.batch.eval.ingestion;

import com.batch.eval.model.PromptItem;

import java.util.Optional;

public final class PromptValidator {
    public Optional<String> validate(PromptItem item) {
        if (item == null) {
            return Optional.of("Row is null");
        }
        if (item.id() == null || item.id().isBlank()) {
            return Optional.of("Missing or blank id");
        }
        if (item.prompt() == null || item.prompt().isBlank()) {
            return Optional.of("Missing or blank prompt");
        }
        if (item.prompt().length() > 100_000) {
            return Optional.of("Prompt exceeds maximum length");
        }
        return Optional.empty();
    }
}
