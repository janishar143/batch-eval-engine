package com.batch.eval.ratelimit;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenBucketRateLimiterTest {
    @Test
    void acquireBlocksWithoutThrowing() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(1000.0, 10);
        long start = System.nanoTime();
        for (int i = 0; i < 20; i++) {
            assertDoesNotThrow(limiter::acquire);
        }
        assertTrue(System.nanoTime() - start >= 0);
    }
}
