package com.ratelimiter.grpc;

import com.ratelimiter.core.RateLimiter;
import com.ratelimiter.monitoring.MetricsCollector;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class RateLimiterGrpcServer {
    private static final Logger logger = LoggerFactory.getLogger(RateLimiterGrpcServer.class);

    private final int port;
    private final Server server;
    private final RateLimiter rateLimiter;
    private final MetricsCollector metricsCollector;
    private final ExecutorService grpcExecutor;
    private final com.ratelimiter.pipeline.AsyncRequestPipeline pipeline;

    public RateLimiterGrpcServer(int port, RateLimiter rateLimiter, MetricsCollector metricsCollector) {
        this(port, rateLimiter, metricsCollector, null);
    }

    public RateLimiterGrpcServer(int port, RateLimiter rateLimiter, MetricsCollector metricsCollector, com.ratelimiter.pipeline.AsyncRequestPipeline pipeline) {
        this.port = port;
        this.rateLimiter = rateLimiter;
        this.metricsCollector = metricsCollector;
        this.pipeline = pipeline;

        // Custom ThreadFactory for clean pool naming
        ThreadFactory threadFactory = new ThreadFactory() {
            private final AtomicInteger counter = new AtomicInteger(1);
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "grpc-worker-" + counter.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
        };

        // Optimized Thread Pool with CallerRunsPolicy backpressure handling
        int cores = Runtime.getRuntime().availableProcessors();
        this.grpcExecutor = new ThreadPoolExecutor(
                cores * 2,
                cores * 8,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5000),
                threadFactory,
                new ThreadPoolExecutor.CallerRunsPolicy()
        );

        // Build Netty server with the custom executor
        this.server = ServerBuilder.forPort(port)
                .addService(new RateLimiterServiceImpl())
                .executor(this.grpcExecutor)
                .build();
    }

    public void start() throws IOException {
        server.start();
        logger.info("gRPC Rate Limiter Server started on port {}", port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down gRPC Server...");
            RateLimiterGrpcServer.this.stop();
            logger.info("gRPC Server shut down.");
        }));
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        grpcExecutor.shutdown();
        try {
            if (!grpcExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                grpcExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            grpcExecutor.shutdownNow();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    private class RateLimiterServiceImpl extends RateLimiterServiceGrpc.RateLimiterServiceImplBase {
        @Override
        public void checkRateLimit(RateLimitRequest request, StreamObserver<RateLimitResponse> responseObserver) {
            metricsCollector.incrementConnections();
            long startNs = System.nanoTime();
            String userId = request.getUserId();
            String endpoint = request.getEndpoint();
            int limit = 100;
            long windowMs = 10000;

            if (pipeline != null) {
                pipeline.submitCheck(userId, endpoint, limit, windowMs, rateLimiter)
                    .thenAccept(decision -> {
                        sendResponse(responseObserver, decision, startNs);
                    })
                    .exceptionally(ex -> {
                        sendError(responseObserver, ex);
                        return null;
                    });
            } else {
                try {
                    RateLimiter.Decision decision = rateLimiter.checkLimit(userId, endpoint, limit, windowMs);
                    sendResponse(responseObserver, decision, startNs);
                } catch (Exception e) {
                    sendError(responseObserver, e);
                }
            }
        }

        private void sendResponse(StreamObserver<RateLimitResponse> responseObserver, RateLimiter.Decision decision, long startNs) {
            RateLimitResponse response = RateLimitResponse.newBuilder()
                    .setAllowed(decision.isAllowed())
                    .setRemainingTokens(decision.getRemainingTokens())
                    .setLimit(decision.getLimit())
                    .setResetTimeMs(decision.getResetTimeMs())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

            long elapsedNs = System.nanoTime() - startNs;
            metricsCollector.recordRequest(decision.isAllowed(), elapsedNs);
            metricsCollector.decrementConnections();
        }

        private void sendError(StreamObserver<RateLimitResponse> responseObserver, Throwable ex) {
            logger.error("Error processing rate limit request", ex);
            responseObserver.onError(io.grpc.Status.INTERNAL
                    .withDescription("Internal server error")
                    .withCause(ex)
                    .asRuntimeException());
            metricsCollector.decrementConnections();
        }
    }
}
