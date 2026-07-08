package com.ratelimiter.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class TokenBucketRateLimiter implements RateLimiter {
    private static final Logger logger = LoggerFactory.getLogger(TokenBucketRateLimiter.class);

    // Lock-free in-memory bucket state
    private static class BucketState {
        final double tokens;
        final long lastRefillTimeMs;

        BucketState(double tokens, long lastRefillTimeMs) {
            this.tokens = tokens;
            this.lastRefillTimeMs = lastRefillTimeMs;
        }
    }

    private final ConcurrentHashMap<String, AtomicReference<BucketState>> localBuckets = new ConcurrentHashMap<>();
    private final JedisPool jedisPool; // null if local-only
    private final LongAdder redisFailureCount = new LongAdder();

    // Redis Token Bucket Lua Script
    private static final String TOKEN_BUCKET_LUA =
            "local key = KEYS[1]\n" +
            "local max_capacity = tonumber(ARGV[1])\n" +
            "local refill_rate = tonumber(ARGV[2]) -- tokens/ms\n" +
            "local now = tonumber(ARGV[3])\n" +
            "local requested = tonumber(ARGV[4])\n" +
            "\n" +
            "local state = redis.call('hmget', key, 'tokens', 'last_updated')\n" +
            "local current_tokens = tonumber(state[1])\n" +
            "local last_updated = tonumber(state[2])\n" +
            "\n" +
            "if not current_tokens then\n" +
            "    current_tokens = max_capacity\n" +
            "    last_updated = now\n" +
            "else\n" +
            "    local elapsed = now - last_updated\n" +
            "    if elapsed > 0 then\n" +
            "        local refill = elapsed * refill_rate\n" +
            "        current_tokens = math.min(max_capacity, current_tokens + refill)\n" +
            "        last_updated = now\n" +
            "    end\n" +
            "end\n" +
            "\n" +
            "if current_tokens >= requested then\n" +
            "    current_tokens = current_tokens - requested\n" +
            "    redis.call('hmset', key, 'tokens', current_tokens, 'last_updated', last_updated)\n" +
            "    redis.call('expire', key, math.ceil((max_capacity / refill_rate) / 1000) * 2)\n" +
            "    return {1, math.floor(current_tokens)}\n" +
            "else\n" +
            "    redis.call('hmset', key, 'tokens', current_tokens, 'last_updated', last_updated)\n" +
            "    redis.call('expire', key, math.ceil((max_capacity / refill_rate) / 1000) * 2)\n" +
            "    return {0, math.floor(current_tokens)}\n" +
            "end";

    private String luaSha;

    public TokenBucketRateLimiter(JedisPool jedisPool) {
        this.jedisPool = jedisPool;
        if (jedisPool != null) {
            try (Jedis jedis = jedisPool.getResource()) {
                this.luaSha = jedis.scriptLoad(TOKEN_BUCKET_LUA);
            } catch (Exception e) {
                logger.warn("Could not pre-load Token Bucket Lua script to Redis. Will load dynamically.", e);
            }
        }
    }

    @Override
    public boolean isAllowed(String userId, String endpoint, int limit, long windowSizeMs) {
        return checkLimit(userId, endpoint, limit, windowSizeMs).isAllowed();
    }

    @Override
    public Decision checkLimit(String userId, String endpoint, int limit, long windowSizeMs) {
        if (jedisPool != null) {
            return checkRedisLimit(userId, endpoint, limit, windowSizeMs);
        } else {
            return checkLocalLimit(userId, endpoint, limit, windowSizeMs);
        }
    }

    // In-memory CAS lock-free token bucket
    private Decision checkLocalLimit(String userId, String endpoint, int limit, long windowSizeMs) {
        double refillRate = (double) limit / windowSizeMs; // tokens per ms
        long now = System.currentTimeMillis();
        String key = userId + ":" + endpoint;

        AtomicReference<BucketState> bucketRef = localBuckets.computeIfAbsent(key, k ->
                new AtomicReference<>(new BucketState(limit, now))
        );

        while (true) {
            BucketState current = bucketRef.get();
            long elapsed = now - current.lastRefillTimeMs;
            double refilled = current.tokens + (elapsed * refillRate);
            double newTokens = Math.min(limit, refilled);

            if (newTokens < 1.0) {
                long resetTimeMs = now + (long) ((1.0 - newTokens) / refillRate);
                return new Decision(false, (int) newTokens, limit, resetTimeMs);
            }

            BucketState next = new BucketState(newTokens - 1.0, now);
            if (bucketRef.compareAndSet(current, next)) {
                long resetTimeMs = now + (long) ((limit - (newTokens - 1.0)) / refillRate);
                return new Decision(true, (int) (newTokens - 1.0), limit, resetTimeMs);
            }
        }
    }

    // Redis Token Bucket with local fallback
    private Decision checkRedisLimit(String userId, String endpoint, int limit, long windowSizeMs) {
        String key = "tokenbucket:" + userId + ":" + endpoint;
        double refillRate = (double) limit / windowSizeMs; // tokens per ms
        long now = System.currentTimeMillis();

        int maxRetries = 3;
        long backoffMs = 50;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try (Jedis jedis = jedisPool.getResource()) {
                if (luaSha == null) {
                    luaSha = jedis.scriptLoad(TOKEN_BUCKET_LUA);
                }

                Object evalResult = jedis.evalsha(
                        luaSha,
                        Collections.singletonList(key),
                        Arrays.asList(String.valueOf(limit), String.valueOf(refillRate), String.valueOf(now), "1")
                );

                if (evalResult instanceof java.util.List) {
                    java.util.List<?> resList = (java.util.List<?>) evalResult;
                    boolean allowed = ((Long) resList.get(0)) == 1;
                    int remaining = ((Long) resList.get(1)).intValue();
                    long resetTimeMs = now + (long) ((limit - remaining) / refillRate);
                    return new Decision(allowed, remaining, limit, resetTimeMs);
                }
            } catch (JedisConnectionException e) {
                logger.warn("Redis connection error on Token Bucket attempt {}/{} for key {}. Retrying...", attempt, maxRetries, key);
                if (attempt < maxRetries) {
                    try { Thread.sleep(backoffMs); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
                    backoffMs *= 2;
                }
            } catch (Exception e) {
                logger.error("Error executing Redis Token Bucket script", e);
                break;
            }
        }

        redisFailureCount.increment();
        logger.error("Redis Token Bucket failed. Falling back to local memory bucket for {}", key);
        return checkLocalLimit(userId, endpoint, limit, windowSizeMs);
    }

    public long getRedisFailureCount() {
        return redisFailureCount.sum();
    }
}
