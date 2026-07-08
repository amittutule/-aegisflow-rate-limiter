package com.ratelimiter.benchmark;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class BenchmarkRunner {

    public static void main(String[] args) {
        System.out.println("==================================================");
        System.out.println("   STARTING JAVA CONCURRENCY BENCHMARK SUITE      ");
        System.out.println("==================================================");

        Map<String, Object> allResults = new HashMap<>();

        // 1. Thread Pool Benchmark
        System.out.println("\n[1/4] Running Thread Pool Benchmark (Raw vs Fixed Pool)...");
        List<ThreadPoolBenchmark.RunResult> tpResults = new ArrayList<>();
        int[] tpCounts = {1000, 5000, 10000};
        for (int count : tpCounts) {
            System.out.println(" -> Running for " + count + " tasks...");
            ThreadPoolBenchmark.RunResult res = ThreadPoolBenchmark.run(count);
            tpResults.add(res);
            System.out.printf("    Raw Thread: %d ms | Fixed Pool: %d ms | OOMs: %d\n",
                    res.rawThreadTimeMs, res.threadPoolTimeMs, res.rawThreadOomCount);
        }
        allResults.put("threadPool", tpResults);

        // 2. Race Condition Demo
        System.out.println("\n[2/4] Running Race Condition Benchmark (Unsafe vs Atomic)...");
        // 10 threads, each incrementing 100,000 times
        RaceConditionDemo.Result rcResult = RaceConditionDemo.run(10, 100000);
        allResults.put("raceCondition", rcResult);
        System.out.printf("    Expected: %d | Unsafe: %d (Corrupted: %.2f%%) | Atomic: %d\n",
                rcResult.expected, rcResult.unsafeActual, rcResult.dataCorruptionPercent, rcResult.atomicActual);

        // 3. Collection Benchmark
        System.out.println("\n[3/4] Running HashMap vs ConcurrentHashMap Benchmark...");
        // 8 threads, each performing 10,000 writes
        CollectionBenchmark.Result collResult = CollectionBenchmark.run(8, 10000);
        allResults.put("collection", collResult);
        System.out.printf("    Expected Size: %d | HashMap Size: %d (TimedOut: %b) | ConcurrentHashMap Size: %d\n",
                collResult.expectedSize, collResult.hashMapSize, collResult.hashMapTimedOut, collResult.concurrentHashMapSize);

        // 4. Locking Strategy Benchmark
        System.out.println("\n[4/6] Running Locking Strategy Benchmark...");
        // 8 threads, 100,000 increments each
        LockingStrategyBenchmark.LockResult[] lockResults = LockingStrategyBenchmark.run(8, 100000);
        allResults.put("locking", lockResults);
        for (LockingStrategyBenchmark.LockResult lr : lockResults) {
            System.out.printf("    %s -> Time: %d ms | Throughput: %.1f ops/sec | p99 Latency: %.1f ns\n",
                    lr.strategy, lr.totalTimeMs, lr.throughputOpsPerSec, lr.p99LatencyNs);
        }

        // 5. HTTP vs gRPC Benchmark
        System.out.println("\n[5/6] Running HTTP vs gRPC Protocol Benchmark...");
        try {
            HttpVsGrpcBenchmark.ComparisonResult httpVsGrpcRes = HttpVsGrpcBenchmark.run(4, 500);
            allResults.put("httpVsGrpc", httpVsGrpcRes);
            System.out.printf("    HTTP -> Time: %d ms | Throughput: %.1f rps | p99 Latency: %.1f ms\n",
                    httpVsGrpcRes.httpTimeMs, httpVsGrpcRes.httpThroughput, httpVsGrpcRes.httpP99Ns / 1000000.0);
            System.out.printf("    gRPC -> Time: %d ms | Throughput: %.1f rps | p99 Latency: %.1f ms\n",
                    httpVsGrpcRes.grpcTimeMs, httpVsGrpcRes.grpcThroughput, httpVsGrpcRes.grpcP99Ns / 1000000.0);
        } catch (Exception e) {
            System.err.println("    [!] HTTP vs gRPC Benchmark failed: " + e.getMessage());
        }

        // 6. Local Memory vs Redis Benchmark
        System.out.println("\n[6/6] Running Local Memory vs Redis Benchmark...");
        try {
            LocalMemoryVsRedisBenchmark.ComparisonResult memVsRedisRes = LocalMemoryVsRedisBenchmark.run("localhost", 6379, 4, 1000);
            allResults.put("localMemoryVsRedis", memVsRedisRes);
            if (memVsRedisRes.redisAvailable) {
                System.out.printf("    Local Memory -> Time: %d ms | Throughput: %.1f rps | p99 Latency: %.1f ms\n",
                        memVsRedisRes.localTimeMs, memVsRedisRes.localThroughput, memVsRedisRes.localP99Ns / 1000000.0);
                System.out.printf("    Redis        -> Time: %d ms | Throughput: %.1f rps | p99 Latency: %.1f ms\n",
                        memVsRedisRes.redisTimeMs, memVsRedisRes.redisThroughput, memVsRedisRes.redisP99Ns / 1000000.0);
            } else {
                System.out.println("    Local Memory -> Time: " + memVsRedisRes.localTimeMs + " ms | Throughput: " + memVsRedisRes.localThroughput + " rps");
                System.out.println("    Redis        -> SKIPPED (Redis server not available)");
            }
        } catch (Exception e) {
            System.err.println("    [!] Memory vs Redis Benchmark failed: " + e.getMessage());
        }

        // Write results to JSON
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        String json = gson.toJson(allResults);
        String outputPath = "benchmark_results.json";
        try (FileWriter writer = new FileWriter(outputPath)) {
            writer.write(json);
            System.out.println("\n==================================================");
            System.out.println("Benchmarks completed! Results saved to: " + outputPath);
            System.out.println("==================================================");
        } catch (IOException e) {
            System.err.println("Error saving benchmark results: " + e.getMessage());
        }
    }
}
