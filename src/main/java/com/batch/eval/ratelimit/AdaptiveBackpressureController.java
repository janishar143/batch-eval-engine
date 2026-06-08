package com.batch.eval.ratelimit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Observes upstream 429/503 signals and adaptively throttles outbound request rate.
 */
public final class AdaptiveBackpressureController {
    private static final Logger log = LoggerFactory.getLogger(AdaptiveBackpressureController.class);

    private final double minRate;
    private final double maxRate;
    private final AtomicReference<TokenBucketRateLimiter> limiter;
    private final AtomicInteger consecutiveRateLimits = new AtomicInteger();
    private final AtomicLong rateLimitEvents = new AtomicLong();

    public AdaptiveBackpressureController(double initialRate, int burstCapacity, double minRate, double maxRate) {
        this.minRate = minRate;
        this.maxRate = maxRate;
        this.limiter = new AtomicReference<>(new TokenBucketRateLimiter(initialRate, burstCapacity));
    }

    public void acquirePermit() {
        limiter.get().acquire();
    }

    public void onSuccess() {
        int streak = consecutiveRateLimits.getAndSet(0);
        if (streak >= 3) {
            increaseRate();
        }
    }

    public void onRateLimited() {
        rateLimitEvents.incrementAndGet();
        int streak = consecutiveRateLimits.incrementAndGet();
        if (streak == 1 || streak % 2 == 0) {
            decreaseRate();
        }
    }

    public long rateLimitEvents() {
        return rateLimitEvents.get();
    }

    private void decreaseRate() {
        TokenBucketRateLimiter current = limiter.get();
        double currentRate = current.currentRatePerSecond();
        double newRate = Math.max(minRate, currentRate * 0.5);
        if (newRate < currentRate) {
            log.warn("Backpressure: decreasing rate from {} to {} req/s", format(currentRate), format(newRate));
            limiter.set(new TokenBucketRateLimiter(newRate, (int) Math.max(1, newRate)));
        }
    }

    private void increaseRate() {
        TokenBucketRateLimiter current = limiter.get();
        double currentRate = current.currentRatePerSecond();
        double newRate = Math.min(maxRate, currentRate * 1.25);
        if (newRate > currentRate) {
            log.info("Backpressure: increasing rate from {} to {} req/s", format(currentRate), format(newRate));
            limiter.set(new TokenBucketRateLimiter(newRate, (int) Math.max(1, newRate * 2)));
        }
    }

    private static String format(double rate) {
        return String.format("%.2f", rate);
    }
}
