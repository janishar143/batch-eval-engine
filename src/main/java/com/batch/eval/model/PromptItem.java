package com.batch.eval.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PromptItem(
        String id,
        String prompt,
        JsonNode metadata
) {
    public PromptItem {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(prompt, "prompt");
    }

    public static PromptItem of(String id, String prompt) {
        return new PromptItem(id, prompt, null);
    }
}
