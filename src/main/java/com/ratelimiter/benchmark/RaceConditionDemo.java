package com.ratelimiter.benchmark;

import java.util.concurrent.atomic.AtomicInteger;

public class RaceConditionDemo {
    private static class UnsafeCounter {
        private int count = 0;
        public void increment() {
            count++;
        }
        public int get() {
            return count;
        }
    }

    public static class Result {
        public int expected;
        public int unsafeActual;
        public long unsafeTimeMs;
        public int atomicActual;
        public long atomicTimeMs;
        public double dataCorruptionPercent;
    }

    public static Result run(int threadCount, int incrementsPerThread) {
        int totalExpected = threadCount * incrementsPerThread;
        Result result = new Result();
        result.expected = totalExpected;

        // 1. Unsafe Shared Counter
        UnsafeCounter unsafeCounter = new UnsafeCounter();
        Thread[] unsafeThreads = new Thread[threadCount];
        long startUnsafe = System.currentTimeMillis();
        for (int i = 0; i < threadCount; i++) {
            unsafeThreads[i] = new Thread(() -> {
                for (int j = 0; j < incrementsPerThread; j++) {
                    unsafeCounter.increment();
                }
            });
            unsafeThreads[i].start();
        }
        for (Thread t : unsafeThreads) {
            try { t.join(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        result.unsafeTimeMs = System.currentTimeMillis() - startUnsafe;
        result.unsafeActual = unsafeCounter.get();
        result.dataCorruptionPercent = ((double) (totalExpected - result.unsafeActual) / totalExpected) * 100.0;

        // 2. Atomic Counter
        AtomicInteger atomicCounter = new AtomicInteger(0);
        Thread[] atomicThreads = new Thread[threadCount];
        long startAtomic = System.currentTimeMillis();
        for (int i = 0; i < threadCount; i++) {
            atomicThreads[i] = new Thread(() -> {
                for (int j = 0; j < incrementsPerThread; j++) {
                    atomicCounter.incrementAndGet();
                }
            });
            atomicThreads[i].start();
        }
        for (Thread t : atomicThreads) {
            try { t.join(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        result.atomicTimeMs = System.currentTimeMillis() - startAtomic;
        result.atomicActual = atomicCounter.get();

        return result;
    }
}
