package com.ratelimiter.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class RateLimiterGrpcClientSimulator {

    public static class SimulationResult {
        public int totalRequests;
        public int allowedRequests;
        public int rejectedRequests;
        public int failedRequests;
        public long durationMs;
        public double throughput;
    }

    public static SimulationResult runSimulation(String host, int port, int threadCount, int requestsPerThread, int userCount) {
        SimulationResult result = new SimulationResult();
        result.totalRequests = threadCount * requestsPerThread;

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        AtomicInteger allowed = new AtomicInteger(0);
        AtomicInteger rejected = new AtomicInteger(0);
        AtomicInteger failed = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();

        for (int t = 0; t < threadCount; t++) {
            executor.submit(() -> {
                // Instantiating a stub per worker thread avoids lock contention on a single shared stub object
                RateLimiterServiceGrpc.RateLimiterServiceBlockingStub blockingStub = RateLimiterServiceGrpc.newBlockingStub(channel);
                for (int i = 0; i < requestsPerThread; i++) {
                    // Randomise user ID to test partitioned rate limiting
                    String userId = "user-" + (int)(Math.random() * userCount);
                    String endpoint = "/api/resource";

                    RateLimitRequest request = RateLimitRequest.newBuilder()
                            .setUserId(userId)
                            .setEndpoint(endpoint)
                            .setTimestamp(System.currentTimeMillis())
                            .build();

                    try {
                        RateLimitResponse response = blockingStub.checkRateLimit(request);
                        if (response.getAllowed()) {
                            allowed.incrementAndGet();
                        } else {
                            rejected.incrementAndGet();
                        }
                    } catch (Exception e) {
                        failed.incrementAndGet();
                    }
                }
            });
        }

        executor.shutdown();
        try {
            // Increase timeout to 300 seconds to ensure high-load simulations complete on virtualized network bridges
            executor.awaitTermination(300, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        result.durationMs = System.currentTimeMillis() - startTime;
        result.allowedRequests = allowed.get();
        result.rejectedRequests = rejected.get();
        result.failedRequests = failed.get();
        result.throughput = result.durationMs > 0 ? (result.totalRequests / (result.durationMs / 1000.0)) : result.totalRequests * 1000.0;

        channel.shutdown();
        try {
            channel.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            channel.shutdownNow();
        }

        return result;
    }
}
