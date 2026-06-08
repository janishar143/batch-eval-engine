package com.batch.eval.ingestion;

import com.batch.eval.model.PromptItem;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PromptValidatorTest {
  private final PromptValidator validator = new PromptValidator();

  @Test
  void acceptsValidPrompt() {
    assertTrue(validator.validate(PromptItem.of("id", "hello")).isEmpty());
  }

  @Test
  void rejectsBlankIdAndPrompt() {
    assertFalse(validator.validate(new PromptItem("", "hello", null)).isEmpty());
    assertFalse(validator.validate(new PromptItem("id", "", null)).isEmpty());
  }
}
