package com.ratelimiter;

import com.ratelimiter.benchmark.BenchmarkRunner;
import com.ratelimiter.core.InMemoryFixedWindowLimiter;
import com.ratelimiter.core.RateLimiter;
import com.ratelimiter.core.TokenBucketRateLimiter;
import com.ratelimiter.grpc.RateLimiterGrpcClientSimulator;
import com.ratelimiter.grpc.RateLimiterGrpcServer;
import com.ratelimiter.monitoring.MetricsCollector;
import com.ratelimiter.monitoring.MonitoringServer;
import com.ratelimiter.pipeline.AsyncRequestPipeline;
import com.ratelimiter.redis.RedisRateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.io.IOException;
import java.time.Duration;

public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            return;
        }

        String command = args[0].toLowerCase();
        switch (command) {
            case "benchmark":
                BenchmarkRunner.main(new String[0]);
                break;
            case "server":
                runServer(args);
                break;
            case "client":
                runClient(args);
                break;
            default:
                System.out.println("Unknown command: " + command);
                printUsage();
        }
    }

    private static void printUsage() {
        System.out.println("Usage:");
        System.out.println("  java -jar target/ratelimiter-service-1.0-SNAPSHOT.jar <command> [options]");
        System.out.println("\nCommands:");
        System.out.println("  benchmark     Runs the Phase 1 concurrency benchmark suite");
        System.out.println("  server        Starts the gRPC rate limiter server and web dashboard");
        System.out.println("                Options: [--port 50051] [--redis-host host] [--redis-port 6379] [--dashboard-port 8080] [--algorithm sliding|tokenbucket]");
        System.out.println("  client        Starts the multi-threaded gRPC client load generator");
        System.out.println("                Options: [--host localhost] [--port 50051] [--threads 10] [--requests 1000] [--users 50]");
    }

    private static void runServer(String[] args) {
        int port = 50051;
        String redisHost = null;
        int redisPort = 6379;
        int dashboardPort = 8080;
        String algorithm = "sliding"; // default to sliding window

        // Parse args
        for (int i = 1; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if ("--redis-host".equals(args[i]) && i + 1 < args.length) {
                redisHost = args[++i];
            } else if ("--redis-port".equals(args[i]) && i + 1 < args.length) {
                redisPort = Integer.parseInt(args[++i]);
            } else if ("--dashboard-port".equals(args[i]) && i + 1 < args.length) {
                dashboardPort = Integer.parseInt(args[++i]);
            } else if ("--algorithm".equals(args[i]) && i + 1 < args.length) {
                algorithm = args[++i].toLowerCase();
            }
        }

        MetricsCollector metricsCollector = new MetricsCollector();
        RateLimiter rateLimiter;
        RedisRateLimiter redisLimiter = null;
        JedisPool jedisPool = null;

        // Setup Rate Limiter
        if (redisHost != null) {
            logger.info("Initializing Redis connection to {}:{}", redisHost, redisPort);
            if ("tokenbucket".equals(algorithm)) {
                JedisPoolConfig poolConfig = new JedisPoolConfig();
                poolConfig.setMaxTotal(64);
                jedisPool = new JedisPool(poolConfig, redisHost, redisPort, 1000);
                rateLimiter = new TokenBucketRateLimiter(jedisPool);
                logger.info("Using Redis-backed Token Bucket rate limiter.");
            } else {
                redisLimiter = new RedisRateLimiter(redisHost, redisPort);
                rateLimiter = redisLimiter;
                logger.info("Using Redis-backed Sliding Window rate limiter.");
            }
        } else {
            logger.info("No Redis host provided. Running with local in-memory limiters.");
            if ("tokenbucket".equals(algorithm)) {
                rateLimiter = new TokenBucketRateLimiter(null);
                logger.info("Using Local Lock-free Token Bucket rate limiter.");
            } else {
                rateLimiter = new InMemoryFixedWindowLimiter();
                logger.info("Using Local Fixed Window rate limiter.");
            }
        }

        // Async Pipeline Setup
        AsyncRequestPipeline pipeline = new AsyncRequestPipeline(5000, Runtime.getRuntime().availableProcessors() * 2);

        // Start gRPC Server
        RateLimiterGrpcServer grpcServer = new RateLimiterGrpcServer(port, rateLimiter, metricsCollector, pipeline);
        
        // Start Monitoring Server
        MonitoringServer monitoringServer = null;
        try {
            monitoringServer = new MonitoringServer(dashboardPort, metricsCollector, redisLimiter, pipeline);
            monitoringServer.start();
        } catch (IOException e) {
            logger.error("Failed to start monitoring server", e);
        }

        try {
            grpcServer.start();
            logger.info("Server is up and running. Press Ctrl+C to terminate.");
            grpcServer.blockUntilShutdown();
        } catch (Exception e) {
            logger.error("Server execution failed", e);
        } finally {
            grpcServer.stop();
            if (monitoringServer != null) {
                monitoringServer.stop();
            }
            if (redisLimiter != null) {
                redisLimiter.close();
            }
            if (jedisPool != null) {
                jedisPool.close();
            }
            pipeline.shutdown();
        }
    }

    private static void runClient(String[] args) {
        String host = "localhost";
        int port = 50051;
        int threads = 10;
        int requests = 1000;
        int users = 50;

        for (int i = 1; i < args.length; i++) {
            if ("--host".equals(args[i]) && i + 1 < args.length) {
                host = args[++i];
            } else if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if ("--threads".equals(args[i]) && i + 1 < args.length) {
                threads = Integer.parseInt(args[++i]);
            } else if ("--requests".equals(args[i]) && i + 1 < args.length) {
                requests = Integer.parseInt(args[++i]);
            } else if ("--users".equals(args[i]) && i + 1 < args.length) {
                users = Integer.parseInt(args[++i]);
            }
        }

        System.out.printf("Starting load simulation to gRPC server at %s:%d...\n", host, port);
        System.out.printf("Configuration: Threads=%d, Requests/Thread=%d, Unique Users=%d\n", threads, requests, users);

        RateLimiterGrpcClientSimulator.SimulationResult res =
                RateLimiterGrpcClientSimulator.runSimulation(host, port, threads, requests, users);

        System.out.println("\n==================================================");
        System.out.println("             LOAD SIMULATION RESULTS              ");
        System.out.println("==================================================");
        System.out.printf("Total Requests Sent:    %d\n", res.totalRequests);
        System.out.printf("Allowed Requests:       %d\n", res.allowedRequests);
        System.out.printf("Rejected Requests:      %d\n", res.rejectedRequests);
        System.out.printf("Failed/Exceptions:      %d\n", res.failedRequests);
        System.out.printf("Duration:               %d ms\n", res.durationMs);
        System.out.printf("Throughput:             %.2f requests/sec\n", res.throughput);
        System.out.println("==================================================");
    }
}
