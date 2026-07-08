package com.ratelimiter.benchmark;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class LockingStrategyBenchmark {

    public static class LockResult {
        public String strategy;
        public long totalTimeMs;
        public double throughputOpsPerSec;
        public double p50LatencyNs;
        public double p95LatencyNs;
        public double p99LatencyNs;
    }

    public static LockResult[] run(int threadCount, int operationsPerThread) {
        LockResult[] results = new LockResult[3];
        results[0] = runSynchronized(threadCount, operationsPerThread);
        results[1] = runReentrantLock(threadCount, operationsPerThread);
        results[2] = runAtomicInteger(threadCount, operationsPerThread);
        return results;
    }

    // 1. Synchronized Block Benchmark
    private static class SynchronizedCounter {
        private int count = 0;
        public synchronized void increment() {
            count++;
        }
        public int get() { return count; }
    }

    private static LockResult runSynchronized(int threadCount, int operationsPerThread) {
        final SynchronizedCounter counter = new SynchronizedCounter();
        Thread[] threads = new Thread[threadCount];
        final long[][] threadLatencies = new long[threadCount][operationsPerThread];

        long startTime = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIndex = t;
            threads[t] = new Thread(() -> {
                long[] lats = threadLatencies[threadIndex];
                for (int i = 0; i < operationsPerThread; i++) {
                    long nsStart = System.nanoTime();
                    counter.increment();
                    lats[i] = System.nanoTime() - nsStart;
                }
            });
            threads[t].start();
        }

        for (Thread t : threads) {
            try { t.join(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        long durationMs = System.currentTimeMillis() - startTime;

        return calculateResult("Synchronized Block", durationMs, threadLatencies, threadCount, operationsPerThread);
    }

    // 2. ReentrantLock Benchmark
    private static class ReentrantLockCounter {
        private int count = 0;
        private final ReentrantLock lock = new ReentrantLock(); // unfair lock for higher throughput

        public void increment() {
            lock.lock();
            try {
                count++;
            } finally {
                lock.unlock();
            }
        }
        public int get() { return count; }
    }

    private static LockResult runReentrantLock(int threadCount, int operationsPerThread) {
        final ReentrantLockCounter counter = new ReentrantLockCounter();
        Thread[] threads = new Thread[threadCount];
        final long[][] threadLatencies = new long[threadCount][operationsPerThread];

        long startTime = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIndex = t;
            threads[t] = new Thread(() -> {
                long[] lats = threadLatencies[threadIndex];
                for (int i = 0; i < operationsPerThread; i++) {
                    long nsStart = System.nanoTime();
                    counter.increment();
                    lats[i] = System.nanoTime() - nsStart;
                }
            });
            threads[t].start();
        }

        for (Thread t : threads) {
            try { t.join(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        long durationMs = System.currentTimeMillis() - startTime;

        return calculateResult("ReentrantLock", durationMs, threadLatencies, threadCount, operationsPerThread);
    }

    // 3. AtomicInteger Benchmark
    private static class AtomicCounter {
        private final AtomicInteger count = new AtomicInteger(0);
        public void increment() {
            count.incrementAndGet();
        }
        public int get() { return count.get(); }
    }

    private static LockResult runAtomicInteger(int threadCount, int operationsPerThread) {
        final AtomicCounter counter = new AtomicCounter();
        Thread[] threads = new Thread[threadCount];
        final long[][] threadLatencies = new long[threadCount][operationsPerThread];

        long startTime = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIndex = t;
            threads[t] = new Thread(() -> {
                long[] lats = threadLatencies[threadIndex];
                for (int i = 0; i < operationsPerThread; i++) {
                    long nsStart = System.nanoTime();
                    counter.increment();
                    lats[i] = System.nanoTime() - nsStart;
                }
            });
            threads[t].start();
        }

        for (Thread t : threads) {
            try { t.join(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        long durationMs = System.currentTimeMillis() - startTime;

        return calculateResult("AtomicInteger", durationMs, threadLatencies, threadCount, operationsPerThread);
    }

    private static LockResult calculateResult(String strategy, long durationMs, long[][] threadLatencies, int threadCount, int operationsPerThread) {
        long totalOps = (long) threadCount * operationsPerThread;
        
        // Merge latencies to find percentiles
        long[] allLatencies = new long[(int) totalOps];
        int destIndex = 0;
        for (int i = 0; i < threadCount; i++) {
            System.arraycopy(threadLatencies[i], 0, allLatencies, destIndex, operationsPerThread);
            destIndex += operationsPerThread;
        }

        Arrays.sort(allLatencies);

        LockResult res = new LockResult();
        res.strategy = strategy;
        res.totalTimeMs = durationMs;
        res.throughputOpsPerSec = durationMs > 0 ? (totalOps / (durationMs / 1000.0)) : totalOps * 1000.0;
        
        int p50Idx = (int) (totalOps * 0.50);
        int p95Idx = (int) (totalOps * 0.95);
        int p99Idx = (int) (totalOps * 0.99);

        res.p50LatencyNs = allLatencies[Math.min(p50Idx, allLatencies.length - 1)];
        res.p95LatencyNs = allLatencies[Math.min(p95Idx, allLatencies.length - 1)];
        res.p99LatencyNs = allLatencies[Math.min(p99Idx, allLatencies.length - 1)];

        return res;
    }
}
