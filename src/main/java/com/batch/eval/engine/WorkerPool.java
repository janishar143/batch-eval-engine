package com.batch.eval.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bounded fan-out executor combining a fixed worker pool with an in-flight semaphore.
 */
public final class WorkerPool implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    private final ExecutorService executor;
    private final Semaphore inFlight;

    public WorkerPool(int workerPoolSize, int maxInFlightRequests) {
        AtomicInteger threadId = new AtomicInteger();
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "batch-eval-worker-" + threadId.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        this.executor = Executors.newFixedThreadPool(workerPoolSize, factory);
        this.inFlight = new Semaphore(maxInFlightRequests);
    }

    public <T> CompletableFuture<T> submit(Callable<T> task) {
        return CompletableFuture.supplyAsync(() -> {
            boolean acquired = false;
            try {
                inFlight.acquire();
                acquired = true;
                return task.call();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted waiting for in-flight permit", e);
            } catch (Exception e) {
                if (e instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new RuntimeException(e);
            } finally {
                if (acquired) {
                    inFlight.release();
                }
            }
        }, executor);
    }

    public <T> CompletableFuture<List<T>> awaitAll(List<CompletableFuture<T>> futures) {
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    List<T> results = new ArrayList<>(futures.size());
                    for (CompletableFuture<T> future : futures) {
                        results.add(future.join());
                    }
                    return results;
                });
    }

    @Override
    public void close() {
        executor.shutdown();
        log.info("Worker pool shut down");
    }
}
