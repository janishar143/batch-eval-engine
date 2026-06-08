package com.batch.eval.inference;

import com.batch.eval.model.PromptItem;
import com.fasterxml.jackson.databind.JsonNode;

public interface InferenceClient {
  record InferenceOutcome(String text, JsonNode rawResponse) {}

  InferenceOutcome invoke(PromptItem prompt) throws InferenceException;
}
