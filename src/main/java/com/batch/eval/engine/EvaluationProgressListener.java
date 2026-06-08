package com.batch.eval.engine;

import com.batch.eval.model.EvaluationResult;
import com.batch.eval.model.PromptItem;

@FunctionalInterface
public interface EvaluationProgressListener {
    void onResult(PromptItem item, EvaluationResult result);
}
