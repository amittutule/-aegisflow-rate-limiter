package com.ratelimiter.benchmark;

import com.google.gson.Gson;
import com.ratelimiter.core.InMemoryFixedWindowLimiter;
import com.ratelimiter.core.RateLimiter;
import com.ratelimiter.grpc.RateLimitRequest;
import com.ratelimiter.grpc.RateLimitResponse;
import com.ratelimiter.grpc.RateLimiterGrpcServer;
import com.ratelimiter.grpc.RateLimiterServiceGrpc;
import com.ratelimiter.monitoring.MetricsCollector;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class HttpVsGrpcBenchmark {

    public static class ComparisonResult {
        public long httpTimeMs;
        public double httpThroughput;
        public double httpP50Ns;
        public double httpP95Ns;
        public double httpP99Ns;
        public int httpFailures;

        public long grpcTimeMs;
        public double grpcThroughput;
        public double grpcP50Ns;
        public double grpcP95Ns;
        public double grpcP99Ns;
        public int grpcFailures;
    }

    public static ComparisonResult run(int threadCount, int requestsPerThread) throws Exception {
        int httpPort = 8081;
        int grpcPort = 50052;
        int totalRequests = threadCount * requestsPerThread;

        RateLimiter rateLimiter = new InMemoryFixedWindowLimiter();
        
        // 1. Start HTTP Server
        HttpServer httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
        httpServer.createContext("/check", new HttpRateLimitHandler(rateLimiter));
        // Use an optimized thread pool for HttpServer
        int cores = Runtime.getRuntime().availableProcessors();
        ExecutorService httpPool = Executors.newFixedThreadPool(cores * 4);
        httpServer.setExecutor(httpPool);
        httpServer.start();

        // 2. Start gRPC Server
        MetricsCollector grpcMetrics = new MetricsCollector();
        RateLimiterGrpcServer grpcServer = new RateLimiterGrpcServer(grpcPort, rateLimiter, grpcMetrics);
        grpcServer.start();

        ComparisonResult result = new ComparisonResult();

        // --- BENCHMARK HTTP ---
        System.out.println("  -> Running HTTP benchmark...");
        ExecutorService httpClientExecutor = Executors.newFixedThreadPool(cores * 2);
        HttpClient httpClient = HttpClient.newBuilder()
                .executor(httpClientExecutor)
                .version(HttpClient.Version.HTTP_1_1)
                .build();

        long[][] httpLatencies = new long[threadCount][requestsPerThread];
        AtomicInteger httpFailures = new AtomicInteger(0);
        ExecutorService httpExecutor = Executors.newFixedThreadPool(threadCount);

        long startHttp = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIdx = t;
            httpExecutor.submit(() -> {
                Gson gson = new Gson();
                long[] lats = httpLatencies[threadIdx];
                for (int i = 0; i < requestsPerThread; i++) {
                    String userId = "user-" + threadIdx;
                    Map<String, String> payload = new HashMap<>();
                    payload.put("userId", userId);
                    payload.put("endpoint", "/api/data");

                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://localhost:" + httpPort + "/check"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(gson.toJson(payload)))
                            .build();

                    long nsStart = System.nanoTime();
                    try {
                        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                        lats[i] = System.nanoTime() - nsStart;
                        if (response.statusCode() != 200) {
                            httpFailures.incrementAndGet();
                        }
                    } catch (Exception e) {
                        lats[i] = System.nanoTime() - nsStart;
                        httpFailures.incrementAndGet();
                    }
                }
            });
        }

        httpExecutor.shutdown();
        httpExecutor.awaitTermination(60, TimeUnit.SECONDS);
        result.httpTimeMs = System.currentTimeMillis() - startHttp;
        result.httpFailures = httpFailures.get();
        result.httpThroughput = result.httpTimeMs > 0 ? (totalRequests / (result.httpTimeMs / 1000.0)) : totalRequests * 1000.0;
        calculateLatencies(httpLatencies, threadCount, requestsPerThread, result, true);

        // --- BENCHMARK gRPC ---
        System.out.println("  -> Running gRPC benchmark...");
        ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcPort)
                .usePlaintext()
                .build();
        RateLimiterServiceGrpc.RateLimiterServiceBlockingStub blockingStub = RateLimiterServiceGrpc.newBlockingStub(channel);

        long[][] grpcLatencies = new long[threadCount][requestsPerThread];
        AtomicInteger grpcFailures = new AtomicInteger(0);
        ExecutorService grpcExecutor = Executors.newFixedThreadPool(threadCount);

        long startGrpc = System.currentTimeMillis();
        for (int t = 0; t < threadCount; t++) {
            final int threadIdx = t;
            grpcExecutor.submit(() -> {
                long[] lats = grpcLatencies[threadIdx];
                for (int i = 0; i < requestsPerThread; i++) {
                    String userId = "user-" + threadIdx;
                    RateLimitRequest request = RateLimitRequest.newBuilder()
                            .setUserId(userId)
                            .setEndpoint("/api/data")
                            .setTimestamp(System.currentTimeMillis())
                            .build();

                    long nsStart = System.nanoTime();
                    try {
                        RateLimitResponse response = blockingStub.checkRateLimit(request);
                        lats[i] = System.nanoTime() - nsStart;
                    } catch (Exception e) {
                        lats[i] = System.nanoTime() - nsStart;
                        grpcFailures.incrementAndGet();
                    }
                }
            });
        }

        grpcExecutor.shutdown();
        grpcExecutor.awaitTermination(60, TimeUnit.SECONDS);
        result.grpcTimeMs = System.currentTimeMillis() - startGrpc;
        result.grpcFailures = grpcFailures.get();
        result.grpcThroughput = result.grpcTimeMs > 0 ? (totalRequests / (result.grpcTimeMs / 1000.0)) : totalRequests * 1000.0;
        calculateLatencies(grpcLatencies, threadCount, requestsPerThread, result, false);

        // Cleanup
        channel.shutdown();
        channel.awaitTermination(5, TimeUnit.SECONDS);
        grpcServer.stop();
        httpServer.stop(0);
        httpPool.shutdownNow();
        httpClientExecutor.shutdownNow();

        return result;
    }

    private static void calculateLatencies(long[][] latencies, int threadCount, int requestsPerThread, ComparisonResult result, boolean isHttp) {
        int total = threadCount * requestsPerThread;
        long[] flat = new long[total];
        int idx = 0;
        for (int i = 0; i < threadCount; i++) {
            System.arraycopy(latencies[i], 0, flat, idx, requestsPerThread);
            idx += requestsPerThread;
        }
        Arrays.sort(flat);

        int p50 = (int) (total * 0.50);
        int p95 = (int) (total * 0.95);
        int p99 = (int) (total * 0.99);

        if (isHttp) {
            result.httpP50Ns = flat[Math.min(p50, total - 1)];
            result.httpP95Ns = flat[Math.min(p95, total - 1)];
            result.httpP99Ns = flat[Math.min(p99, total - 1)];
        } else {
            result.grpcP50Ns = flat[Math.min(p50, total - 1)];
            result.grpcP95Ns = flat[Math.min(p95, total - 1)];
            result.grpcP99Ns = flat[Math.min(p99, total - 1)];
        }
    }

    static class HttpRateLimitHandler implements HttpHandler {
        private final RateLimiter rateLimiter;
        private final Gson gson = new Gson();

        HttpRateLimitHandler(RateLimiter rateLimiter) {
            this.rateLimiter = rateLimiter;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            try (InputStreamReader reader = new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8)) {
                Map<?, ?> reqMap = gson.fromJson(reader, Map.class);
                String userId = (String) reqMap.get("userId");
                String endpoint = (String) reqMap.get("endpoint");

                RateLimiter.Decision decision = rateLimiter.checkLimit(userId, endpoint, 100, 10000);

                Map<String, Object> respMap = new HashMap<>();
                respMap.put("allowed", decision.isAllowed());
                respMap.put("remainingTokens", decision.getRemainingTokens());
                respMap.put("limit", decision.getLimit());
                respMap.put("resetTimeMs", decision.getResetTimeMs());

                byte[] responseBytes = gson.toJson(respMap).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, responseBytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(responseBytes);
                }
            } catch (Exception e) {
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }
}
