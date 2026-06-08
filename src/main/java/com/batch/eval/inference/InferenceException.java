package com.batch.eval.inference;

public class InferenceException extends Exception {
    private final int httpStatus;
    private final boolean retryable;

    public InferenceException(String message, int httpStatus, boolean retryable) {
        super(message);
        this.httpStatus = httpStatus;
        this.retryable = retryable;
    }

    public InferenceException(String message, Throwable cause, boolean retryable) {
        super(message, cause);
        this.httpStatus = -1;
        this.retryable = retryable;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public boolean retryable() {
        return retryable;
    }

    public boolean rateLimited() {
        return httpStatus == 429;
    }
}
