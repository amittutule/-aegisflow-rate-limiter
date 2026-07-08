package com.ratelimiter.core;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class InMemoryFixedWindowLimiter implements RateLimiter {

    private static class WindowInfo {
        final long windowStart;
        final AtomicInteger count;

        WindowInfo(long windowStart) {
            this.windowStart = windowStart;
            // Initialize with 0 count so increments start from 1
            this.count = new AtomicInteger(0);
        }
    }

    private final ConcurrentHashMap<String, WindowInfo> map = new ConcurrentHashMap<>();

    @Override
    public boolean isAllowed(String userId, String endpoint, int limit, long windowSizeMs) {
        return checkLimit(userId, endpoint, limit, windowSizeMs).isAllowed();
    }

    @Override
    public Decision checkLimit(String userId, String endpoint, int limit, long windowSizeMs) {
        long now = System.currentTimeMillis();
        String key = userId + ":" + endpoint;

        // Atomically retrieve or establish the current window
        WindowInfo active = map.compute(key, (k, existing) -> {
            if (existing == null || now - existing.windowStart >= windowSizeMs) {
                return new WindowInfo(now);
            }
            return existing;
        });

        int current = active.count.incrementAndGet();
        long resetTimeMs = active.windowStart + windowSizeMs;
        long remaining = Math.max(0, limit - current);

        if (current <= limit) {
            return new Decision(true, (int) remaining, limit, resetTimeMs);
        } else {
            return new Decision(false, 0, limit, resetTimeMs);
        }
    }

    // Expose memory size for diagnostics/monitoring
    public int getActiveKeysCount() {
        return map.size();
    }

    // Clean up expired windows to prevent memory leaks
    public void cleanup(long windowSizeMs) {
        long now = System.currentTimeMillis();
        map.entrySet().removeIf(entry -> now - entry.getValue().windowStart >= windowSizeMs);
    }
}
