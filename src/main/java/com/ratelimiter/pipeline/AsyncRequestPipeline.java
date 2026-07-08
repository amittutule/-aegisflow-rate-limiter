package com.ratelimiter.pipeline;

import com.ratelimiter.core.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class AsyncRequestPipeline {
    private static final Logger logger = LoggerFactory.getLogger(AsyncRequestPipeline.class);

    private final ThreadPoolExecutor workerPool;
    private final int queueCapacity;

    public AsyncRequestPipeline(int queueCapacity, int workerThreads) {
        this.queueCapacity = queueCapacity;
        
        BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(queueCapacity);
        
        ThreadFactory threadFactory = new ThreadFactory() {
            private final AtomicInteger counter = new AtomicInteger(1);
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "async-pipeline-worker-" + counter.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
        };

        // Bounded thread pool with AbortPolicy to trigger backpressure when queue is saturated
        this.workerPool = new ThreadPoolExecutor(
                workerThreads,
                workerThreads,
                0L, TimeUnit.MILLISECONDS,
                queue,
                threadFactory,
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    public CompletableFuture<RateLimiter.Decision> submitCheck(
            String userId, 
            String endpoint, 
            int limit, 
            long windowSizeMs, 
            RateLimiter rateLimiter
    ) {
        CompletableFuture<RateLimiter.Decision> future = new CompletableFuture<>();

        try {
            workerPool.submit(() -> {
                try {
                    // Simulate 2ms network/DB round-trip latency to demonstrate queue load
                    Thread.sleep(2);
                    RateLimiter.Decision decision = executeWithRetry(() -> 
                            rateLimiter.checkLimit(userId, endpoint, limit, windowSizeMs)
                    );
                    future.complete(decision);
                } catch (Exception e) {
                    logger.error("Async check failed for user: {}", userId, e);
                    future.completeExceptionally(e);
                }
            });
        } catch (RejectedExecutionException e) {
            // Queue is full - backpressure in effect. Reject request with 0 remaining tokens
            logger.warn("Pipeline queue full! Applying backpressure and rejecting request for user: {}", userId);
            future.complete(new RateLimiter.Decision(false, 0, limit, System.currentTimeMillis()));
        }

        return future;
    }

    private RateLimiter.Decision executeWithRetry(Callable<RateLimiter.Decision> task) throws Exception {
        int maxAttempts = 3;
        long backoffMs = 50;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return task.call();
            } catch (Exception e) {
                if (attempt == maxAttempts) {
                    throw e;
                }
                logger.warn("Transient error inside pipeline, retrying attempt {}/{}...", attempt, maxAttempts);
                Thread.sleep(backoffMs);
                backoffMs *= 2; // exponential backoff
            }
        }
        throw new RuntimeException("Retry loop exited unexpectedly");
    }

    public int getQueueSize() {
        return workerPool.getQueue().size();
    }

    public int getQueueCapacity() {
        return queueCapacity;
    }

    public int getActiveCount() {
        return workerPool.getActiveCount();
    }

    public void shutdown() {
        workerPool.shutdown();
        try {
            if (!workerPool.awaitTermination(5, TimeUnit.SECONDS)) {
                workerPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            workerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
