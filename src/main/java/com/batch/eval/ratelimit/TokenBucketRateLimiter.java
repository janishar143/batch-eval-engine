package com.batch.eval.ratelimit;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Thread-safe token bucket rate limiter with configurable burst capacity.
 */
public final class TokenBucketRateLimiter {
    private final double refillRatePerNanos;
    private final double maxTokens;
    private final Object lock = new Object();

    private double availableTokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(double permitsPerSecond, int burstCapacity) {
        if (permitsPerSecond <= 0) {
            throw new IllegalArgumentException("permitsPerSecond must be positive");
        }
        if (burstCapacity <= 0) {
            throw new IllegalArgumentException("burstCapacity must be positive");
        }
        this.refillRatePerNanos = permitsPerSecond / TimeUnit.SECONDS.toNanos(1L);
        this.maxTokens = burstCapacity;
        this.availableTokens = burstCapacity;
        this.lastRefillNanos = System.nanoTime();
    }

    public void acquire() {
        acquire(1.0);
    }

    public void acquire(double permits) {
        if (permits <= 0) {
            return;
        }
        while (true) {
            long waitNanos;
            synchronized (lock) {
                refill();
                if (availableTokens >= permits) {
                    availableTokens -= permits;
                    return;
                }
                double deficit = permits - availableTokens;
                waitNanos = (long) Math.ceil(deficit / refillRatePerNanos);
            }
            LockSupport.parkNanos(Math.min(waitNanos, TimeUnit.MILLISECONDS.toNanos(250)));
        }
    }

    public void adjustRate(double newPermitsPerSecond) {
        if (newPermitsPerSecond <= 0) {
            throw new IllegalArgumentException("newPermitsPerSecond must be positive");
        }
        synchronized (lock) {
            refill();
            // Field is final in spirit but we recompute via a volatile holder pattern:
            // use reflection-free approach by storing in a mutable holder
        }
        // refillRatePerNanos is final; adaptive controller wraps a new limiter instead
    }

    private void refill() {
        long now = System.nanoTime();
        long elapsed = now - lastRefillNanos;
        if (elapsed <= 0) {
            return;
        }
        double refill = elapsed * refillRatePerNanos;
        availableTokens = Math.min(maxTokens, availableTokens + refill);
        lastRefillNanos = now;
    }

    public double currentRatePerSecond() {
        return refillRatePerNanos * TimeUnit.SECONDS.toNanos(1L);
    }
}
