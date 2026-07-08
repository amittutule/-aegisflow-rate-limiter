package com.ratelimiter.redis;

import com.ratelimiter.core.InMemoryFixedWindowLimiter;
import com.ratelimiter.core.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;

public class RedisRateLimiter implements RateLimiter {
    private static final Logger logger = LoggerFactory.getLogger(RedisRateLimiter.class);

    private final JedisPool jedisPool;
    private final InMemoryFixedWindowLimiter fallbackLimiter;
    private final LongAdder redisFailureCount = new LongAdder();

    // Lua Script for Atomic Sliding Window Rate Limiting using Sorted Sets (ZSET)
    private static final String SLIDING_WINDOW_LUA =
            "local key = KEYS[1]\n" +
            "local now = tonumber(ARGV[1])\n" +
            "local window = tonumber(ARGV[2])\n" +
            "local limit = tonumber(ARGV[3])\n" +
            "local member = ARGV[4]\n" +
            "\n" +
            "-- Remove old requests outside the sliding window\n" +
            "redis.call('zremrangebyscore', key, 0, now - window)\n" +
            "\n" +
            "-- Count current requests in this window\n" +
            "local current_requests = redis.call('zcard', key)\n" +
            "\n" +
            "if current_requests < limit then\n" +
            "    -- Add this request timestamp\n" +
            "    redis.call('zadd', key, now, member)\n" +
            "    -- Set expire time on set to self-destruct if idle\n" +
            "    redis.call('expire', key, math.ceil(window / 1000) * 2)\n" +
            "    return {1, limit - current_requests - 1}\n" +
            "else\n" +
            "    return {0, 0}\n" +
            "end";

    private String luaSha;

    public RedisRateLimiter(String host, int port) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(128);
        poolConfig.setMaxIdle(64);
        poolConfig.setMinIdle(16);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setTestOnReturn(true);
        poolConfig.setMaxWait(Duration.ofMillis(500)); // tight timeout

        this.jedisPool = new JedisPool(poolConfig, host, port, 1000); // 1s connection/so timeout
        this.fallbackLimiter = new InMemoryFixedWindowLimiter();
        
        // Load the Lua script into Redis cache
        try (Jedis jedis = jedisPool.getResource()) {
            this.luaSha = jedis.scriptLoad(SLIDING_WINDOW_LUA);
            logger.info("Loaded sliding window Lua script to Redis. SHA: {}", luaSha);
        } catch (Exception e) {
            logger.warn("Could not pre-load Lua script on startup. Will load dynamically.", e);
        }
    }

    @Override
    public boolean isAllowed(String userId, String endpoint, int limit, long windowSizeMs) {
        return checkLimit(userId, endpoint, limit, windowSizeMs).isAllowed();
    }

    @Override
    public Decision checkLimit(String userId, String endpoint, int limit, long windowSizeMs) {
        String key = "ratelimit:" + userId + ":" + endpoint;
        long now = System.currentTimeMillis();
        String member = now + ":" + UUID.randomUUID().toString().substring(0, 8);

        int maxRetries = 3;
        long backoffMs = 50;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try (Jedis jedis = jedisPool.getResource()) {
                if (luaSha == null) {
                    luaSha = jedis.scriptLoad(SLIDING_WINDOW_LUA);
                }

                // Execute the script
                Object evalResult = jedis.evalsha(
                        luaSha,
                        Collections.singletonList(key),
                        Arrays.asList(String.valueOf(now), String.valueOf(windowSizeMs), String.valueOf(limit), member)
                );

                if (evalResult instanceof java.util.List) {
                    java.util.List<?> resList = (java.util.List<?>) evalResult;
                    boolean allowed = ((Long) resList.get(0)) == 1;
                    int remaining = ((Long) resList.get(1)).intValue();
                    long resetTimeMs = now + windowSizeMs;
                    return new Decision(allowed, remaining, limit, resetTimeMs);
                }
            } catch (JedisConnectionException e) {
                logger.warn("Redis connection error on attempt {}/{} for key {}. Retrying...", attempt, maxRetries, key);
                if (attempt < maxRetries) {
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    backoffMs *= 2; // exponential backoff
                }
            } catch (Exception e) {
                logger.error("Non-transient error in RedisRateLimiter", e);
                break; // don't retry for syntax or type errors
            }
        }

        // Degradation / Fallback to local memory limiter
        redisFailureCount.increment();
        logger.error("Redis operation failed after retries. Falling back to local in-memory limiter for {}", key);
        return fallbackLimiter.checkLimit(userId, endpoint, limit, windowSizeMs);
    }

    public long getRedisFailureCount() {
        return redisFailureCount.sum();
    }

    public void close() {
        if (jedisPool != null) {
            jedisPool.close();
        }
    }
}
