package com.ratelimiter.monitoring;

import com.google.gson.Gson;
import com.ratelimiter.pipeline.AsyncRequestPipeline;
import com.ratelimiter.redis.RedisRateLimiter;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;

public class MonitoringServer {
    private static final Logger logger = LoggerFactory.getLogger(MonitoringServer.class);

    private final HttpServer server;
    private final MetricsCollector metricsCollector;
    private final RedisRateLimiter redisRateLimiter;
    private final AsyncRequestPipeline pipeline;

    public MonitoringServer(int port, MetricsCollector metricsCollector, RedisRateLimiter redisRateLimiter, AsyncRequestPipeline pipeline) throws IOException {
        this.metricsCollector = metricsCollector;
        this.redisRateLimiter = redisRateLimiter;
        this.pipeline = pipeline;

        this.server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.createContext("/", new StaticResourceHandler("/web/index.html", "text/html"));
        server.createContext("/index.css", new StaticResourceHandler("/web/index.css", "text/css"));
        server.createContext("/api/metrics", new MetricsHandler());
        server.createContext("/api/benchmarks", new BenchmarkHandler());

        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor()); // Use modern virtual threads if supported, or a standard cached thread pool
    }

    public void start() {
        server.start();
        logger.info("Monitoring Dashboard Server started on port {}", server.getAddress().getPort());
    }

    public void stop() {
        server.stop(1);
        logger.info("Monitoring Dashboard Server stopped.");
    }

    private static class StaticResourceHandler implements HttpHandler {
        private final String resourcePath;
        private final String contentType;

        StaticResourceHandler(String resourcePath, String contentType) {
            this.resourcePath = resourcePath;
            this.contentType = contentType;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try (InputStream is = getClass().getResourceAsStream(resourcePath)) {
                if (is == null) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                byte[] bytes = is.readAllBytes();
                exchange.getResponseHeaders().set("Content-Type", contentType);
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            } catch (Exception e) {
                logger.error("Error serving static resource: {}", resourcePath, e);
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    private class MetricsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                Map<String, Object> metrics = new HashMap<>();
                metrics.put("totalRequests", metricsCollector.getTotalCount());
                metrics.put("acceptedRequests", metricsCollector.getAcceptedCount());
                metrics.put("rejectedRequests", metricsCollector.getRejectedCount());
                metrics.put("recentRps", metricsCollector.getRecentRps());

                double[] percentiles = metricsCollector.getLatencyPercentilesNs();
                metrics.put("p50LatencyNs", percentiles[0]);
                metrics.put("p95LatencyNs", percentiles[1]);
                metrics.put("p99LatencyNs", percentiles[2]);

                metrics.put("activeConnections", metricsCollector.getActiveConnections());
                metrics.put("redisFailures", redisRateLimiter != null ? redisRateLimiter.getRedisFailureCount() : 0);
                metrics.put("queueSize", pipeline != null ? pipeline.getQueueSize() : 0);
                metrics.put("queueCapacity", pipeline != null ? pipeline.getQueueCapacity() : 0);

                Gson gson = new Gson();
                byte[] responseBytes = gson.toJson(metrics).getBytes();

                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
                exchange.sendResponseHeaders(200, responseBytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(responseBytes);
                }
            } catch (Exception e) {
                logger.error("Error serving metrics", e);
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    private static class BenchmarkHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Path path = Paths.get("benchmark_results.json");
            byte[] responseBytes;
            if (Files.exists(path)) {
                responseBytes = Files.readAllBytes(path);
            } else {
                responseBytes = "{}".getBytes();
            }

            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.sendResponseHeaders(200, responseBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(responseBytes);
            }
        }
    }
}
