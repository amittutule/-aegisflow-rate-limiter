package com.ratelimiter.core;

public interface RateLimiter {
    
    boolean isAllowed(String userId, String endpoint, int limit, long windowSizeMs);
    
    Decision checkLimit(String userId, String endpoint, int limit, long windowSizeMs);

    class Decision {
        private final boolean allowed;
        private final int remainingTokens;
        private final int limit;
        private final long resetTimeMs;

        public Decision(boolean allowed, int remainingTokens, int limit, long resetTimeMs) {
            this.allowed = allowed;
            this.remainingTokens = remainingTokens;
            this.limit = limit;
            this.resetTimeMs = resetTimeMs;
        }

        public boolean isAllowed() {
            return allowed;
        }

        public int getRemainingTokens() {
            return remainingTokens;
        }

        public int getLimit() {
            return limit;
        }

        public long getResetTimeMs() {
            return resetTimeMs;
        }
    }
}
