package com.example.kafka.connect.http.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Simple token bucket rate limiter for HTTP requests
 */
public class RateLimiter {
    
    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);
    
    private final int maxTokens;
    private final long refillIntervalMs;
    private int availableTokens;
    private long lastRefillTime;
    
    public RateLimiter(int requestsPerSecond) {
        this.maxTokens = requestsPerSecond;
        this.availableTokens = requestsPerSecond;
        this.refillIntervalMs = 1000; // 1 second
        this.lastRefillTime = System.currentTimeMillis();
    }
    
    /**
     * Acquire a token for making a request
     * @return true if token acquired, false if rate limit exceeded
     */
    public synchronized boolean acquire() {
        refillTokens();
        
        if (availableTokens > 0) {
            availableTokens--;
            log.debug("Token acquired. Available tokens: {}", availableTokens);
            return true;
        } else {
            log.debug("Rate limit exceeded. No tokens available");
            return false;
        }
    }
    
    /**
     * Acquire a token, waiting if necessary
     * @param timeoutMs maximum time to wait in milliseconds
     * @return true if token acquired, false if timeout
     */
    public boolean acquireWithTimeout(long timeoutMs) {
        long startTime = System.currentTimeMillis();
        
        while (System.currentTimeMillis() - startTime < timeoutMs) {
            if (acquire()) {
                return true;
            }
            
            try {
                Thread.sleep(10); // Small sleep to avoid busy waiting
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        
        log.warn("Rate limiter timeout after {}ms", timeoutMs);
        return false;
    }
    
    /**
     * Force acquire a token (for urgent requests)
     */
    public synchronized void forceAcquire() {
        availableTokens = Math.max(0, availableTokens - 1);
        log.debug("Token force acquired. Available tokens: {}", availableTokens);
    }
    
    private void refillTokens() {
        long currentTime = System.currentTimeMillis();
        long timePassed = currentTime - lastRefillTime;
        
        if (timePassed >= refillIntervalMs) {
            int tokensToAdd = (int) (timePassed / refillIntervalMs) * maxTokens;
            availableTokens = Math.min(maxTokens, availableTokens + tokensToAdd);
            lastRefillTime = currentTime;
            
            log.debug("Refilled {} tokens. Available tokens: {}", tokensToAdd, availableTokens);
        }
    }
    
    public int getAvailableTokens() {
        return availableTokens;
    }
    
    public int getMaxTokens() {
        return maxTokens;
    }
    
    public double getUtilizationRate() {
        return (double) (maxTokens - availableTokens) / maxTokens;
    }
}
