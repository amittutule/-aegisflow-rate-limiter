package com.ratelimiter.benchmark;

import com.ratelimiter.core.InMemoryFixedWindowLimiter;
import com.ratelimiter.core.RateLimiter;
import com.ratelimiter.redis.RedisRateLimiter;
import redis.clients.jedis.Jedis;

import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class LocalMemoryVsRedisBenchmark {

    public static class ComparisonResult {
        public boolean redisAvailable;
        public long localTimeMs;
        public double localThroughput;
        public double localP50Ns;
        public double localP95Ns;
        public double localP99Ns;

        public long redisTimeMs;
        public double redisThroughput;
        public double redisP50Ns;
        public double redisP95Ns;
        public double redisP99Ns;
    }

    public static boolean checkRedisConnection(String host, int port) {
        try (Jedis jedis = new Jedis(host, port)) {
            return "PONG".equals(jedis.ping());
        } catch (Exception e) {
            return false;
        }
    }

    public static ComparisonResult run(String redisHost, int redisPort, int threadCount, int operationsPerThread) {
        ComparisonResult result = new ComparisonResult();
        int totalOps = threadCount * operationsPerThread;

        // 1. Local Memory Limiter
        System.out.println("  -> Running Local In-Memory Limiter...");
        RateLimiter localLimiter = new InMemoryFixedWindowLimiter();
        long[][] localLatencies = new long[threadCount][operationsPerThread];
        ExecutorService localExecutor = Executors.newFixedThreadPool(threadCount);

        long startLocal = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIdx = t;
            localExecutor.submit(() -> {
                long[] lats = localLatencies[threadIdx];
                for (int i = 0; i < operationsPerThread; i++) {
                    String userId = "user-" + (i % 50);
                    long nsStart = System.nanoTime();
                    localLimiter.checkLimit(userId, "/api/resource", 100, 10000);
                    lats[i] = System.nanoTime() - nsStart;
                }
            });
        }
        localExecutor.shutdown();
        try { localExecutor.awaitTermination(60, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        result.localTimeMs = System.currentTimeMillis() - startLocal;
        result.localThroughput = result.localTimeMs > 0 ? (totalOps / (result.localTimeMs / 1000.0)) : totalOps * 1000.0;
        calculateLatencies(localLatencies, threadCount, operationsPerThread, result, true);

        // 2. Redis Limiter (if available)
        result.redisAvailable = checkRedisConnection(redisHost, redisPort);
        if (!result.redisAvailable) {
            System.out.println("  [!] Redis not available at " + redisHost + ":" + redisPort + ". Skipping Redis portion of benchmark.");
            return result;
        }

        System.out.println("  -> Running Redis Sliding Window Limiter...");
        RedisRateLimiter redisLimiter = new RedisRateLimiter(redisHost, redisPort);
        long[][] redisLatencies = new long[threadCount][operationsPerThread];
        ExecutorService redisExecutor = Executors.newFixedThreadPool(threadCount);

        long startRedis = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIdx = t;
            redisExecutor.submit(() -> {
                long[] lats = redisLatencies[threadIdx];
                for (int i = 0; i < operationsPerThread; i++) {
                    String userId = "user-" + (i % 50);
                    long nsStart = System.nanoTime();
                    redisLimiter.checkLimit(userId, "/api/resource", 100, 10000);
                    lats[i] = System.nanoTime() - nsStart;
                }
            });
        }
        redisExecutor.shutdown();
        try { redisExecutor.awaitTermination(60, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        result.redisTimeMs = System.currentTimeMillis() - startRedis;
        result.redisThroughput = result.redisTimeMs > 0 ? (totalOps / (result.redisTimeMs / 1000.0)) : totalOps * 1000.0;
        calculateLatencies(redisLatencies, threadCount, operationsPerThread, result, false);

        redisLimiter.close();
        return result;
    }

    private static void calculateLatencies(long[][] latencies, int threadCount, int operationsPerThread, ComparisonResult result, boolean isLocal) {
        int total = threadCount * operationsPerThread;
        long[] flat = new long[total];
        int idx = 0;
        for (int i = 0; i < threadCount; i++) {
            System.arraycopy(latencies[i], 0, flat, idx, operationsPerThread);
            idx += operationsPerThread;
        }
        Arrays.sort(flat);

        int p50 = (int) (total * 0.50);
        int p95 = (int) (total * 0.95);
        int p99 = (int) (total * 0.99);

        if (isLocal) {
            result.localP50Ns = flat[Math.min(p50, total - 1)];
            result.localP95Ns = flat[Math.min(p95, total - 1)];
            result.localP99Ns = flat[Math.min(p99, total - 1)];
        } else {
            result.redisP50Ns = flat[Math.min(p50, total - 1)];
            result.redisP95Ns = flat[Math.min(p95, total - 1)];
            result.redisP99Ns = flat[Math.min(p99, total - 1)];
        }
    }
}
