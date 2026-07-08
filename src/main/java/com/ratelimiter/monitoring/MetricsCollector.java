package com.ratelimiter.monitoring;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

public class MetricsCollector {

    private final LongAdder acceptedCount = new LongAdder();
    private final LongAdder rejectedCount = new LongAdder();

    // Throughput sliding window (10 seconds)
    private static final int WINDOW_SIZE_SEC = 10;
    private final LongAdder[] throughputBuckets = new LongAdder[WINDOW_SIZE_SEC];
    private final long[] bucketSeconds = new long[WINDOW_SIZE_SEC];

    // Circular latency buffer (last 10,000 requests)
    private static final int LATENCY_BUFFER_SIZE = 10000;
    private final long[] latencyBufferNs = new long[LATENCY_BUFFER_SIZE];
    private final AtomicInteger latencyIndex = new AtomicInteger(0);

    // Active requests count
    private final AtomicInteger activeConnections = new AtomicInteger(0);

    public MetricsCollector() {
        for (int i = 0; i < WINDOW_SIZE_SEC; i++) {
            throughputBuckets[i] = new LongAdder();
            bucketSeconds[i] = -1;
        }
    }

    public void incrementConnections() {
        activeConnections.incrementAndGet();
    }

    public void decrementConnections() {
        activeConnections.decrementAndGet();
    }

    public int getActiveConnections() {
        return activeConnections.get();
    }

    public void recordRequest(boolean allowed, long latencyNs) {
        if (allowed) {
            acceptedCount.increment();
        } else {
            rejectedCount.increment();
        }

        // Record throughput bucket
        long nowMs = System.currentTimeMillis();
        long second = nowMs / 1000;
        int idx = (int) (second % WINDOW_SIZE_SEC);

        if (bucketSeconds[idx] != second) {
            synchronized (throughputBuckets[idx]) {
                if (bucketSeconds[idx] != second) {
                    throughputBuckets[idx].reset();
                    bucketSeconds[idx] = second;
                }
            }
        }
        throughputBuckets[idx].increment();

        // Record latency (lock-free ring buffer)
        int latIdx = Math.abs(latencyIndex.getAndIncrement() % LATENCY_BUFFER_SIZE);
        latencyBufferNs[latIdx] = latencyNs;
    }

    public long getAcceptedCount() {
        return acceptedCount.sum();
    }

    public long getRejectedCount() {
        return rejectedCount.sum();
    }

    public long getTotalCount() {
        return getAcceptedCount() + getRejectedCount();
    }

    // Returns requests per second over the last completed seconds
    public double getRecentRps() {
        long currentSecond = System.currentTimeMillis() / 1000;
        long totalRequests = 0;
        int activeBuckets = 0;

        for (int i = 0; i < WINDOW_SIZE_SEC; i++) {
            long sec = bucketSeconds[i];
            // Only count buckets that are within the window and not the current active second (to avoid partial second counts)
            if (sec != -1 && currentSecond - sec < WINDOW_SIZE_SEC && sec != currentSecond) {
                totalRequests += throughputBuckets[i].sum();
                activeBuckets++;
            }
        }
        return activeBuckets > 0 ? (double) totalRequests / activeBuckets : 0.0;
    }

    public double[] getLatencyPercentilesNs() {
        int size = Math.min(latencyIndex.get(), LATENCY_BUFFER_SIZE);
        if (size <= 0) {
            return new double[]{0.0, 0.0, 0.0};
        }

        long[] copy = new long[size];
        System.arraycopy(latencyBufferNs, 0, copy, 0, size);
        Arrays.sort(copy);

        int p50Idx = (int) (size * 0.50);
        int p95Idx = (int) (size * 0.95);
        int p99Idx = (int) (size * 0.99);

        return new double[]{
            copy[Math.min(p50Idx, size - 1)],
            copy[Math.min(p95Idx, size - 1)],
            copy[Math.min(p99Idx, size - 1)]
        };
    }
}
