package com.ratelimiter.benchmark;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class CollectionBenchmark {

    public static class Result {
        public int expectedSize;
        public int hashMapSize;
        public long hashMapTimeMs;
        public int hashMapExceptions;
        public boolean hashMapTimedOut;
        public int concurrentHashMapSize;
        public long concurrentHashMapTimeMs;
    }

    public static Result run(int threadCount, int operationsPerThread) {
        Result result = new Result();
        result.expectedSize = threadCount * operationsPerThread;

        // 1. HashMap under unsynchronized concurrent writes
        Map<String, String> unsafeMap = new HashMap<>();
        ExecutorService unsafeExecutor = Executors.newFixedThreadPool(threadCount);
        AtomicInteger unsafeExceptions = new AtomicInteger(0);
        long startUnsafe = System.currentTimeMillis();

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            unsafeExecutor.submit(() -> {
                try {
                    for (int i = 0; i < operationsPerThread; i++) {
                        // Create unique keys across threads
                        unsafeMap.put("Key-" + threadId + "-" + i, "Value-" + i);
                    }
                } catch (Exception e) {
                    unsafeExceptions.incrementAndGet();
                }
            });
        }

        unsafeExecutor.shutdown();
        boolean finishedUnsafe = false;
        try {
            finishedUnsafe = unsafeExecutor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        result.hashMapTimeMs = System.currentTimeMillis() - startUnsafe;
        result.hashMapTimedOut = !finishedUnsafe;
        result.hashMapExceptions = unsafeExceptions.get();
        try {
            result.hashMapSize = unsafeMap.size();
        } catch (Exception e) {
            // Concurrent read of a corrupted HashMap can also throw NPE or CME
            result.hashMapSize = -1;
            result.hashMapExceptions++;
        }

        if (!finishedUnsafe) {
            unsafeExecutor.shutdownNow();
        }

        // 2. ConcurrentHashMap under concurrent writes
        Map<String, String> safeMap = new ConcurrentHashMap<>();
        ExecutorService safeExecutor = Executors.newFixedThreadPool(threadCount);
        long startSafe = System.currentTimeMillis();

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            safeExecutor.submit(() -> {
                for (int i = 0; i < operationsPerThread; i++) {
                    safeMap.put("Key-" + threadId + "-" + i, "Value-" + i);
                }
            });
        }

        safeExecutor.shutdown();
        try {
            safeExecutor.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        result.concurrentHashMapTimeMs = System.currentTimeMillis() - startSafe;
        result.concurrentHashMapSize = safeMap.size();

        return result;
    }
}
