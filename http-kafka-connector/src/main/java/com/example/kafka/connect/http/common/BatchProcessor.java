package com.example.kafka.connect.http.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Generic batch processor for HTTP connector
 */
public class BatchProcessor<T> {
    
    private static final Logger log = LoggerFactory.getLogger(BatchProcessor.class);
    
    private final int batchSize;
    private final long batchTimeoutMs;
    private final BlockingQueue<T> queue;
    private volatile boolean running;
    
    public BatchProcessor(int batchSize, long batchTimeoutMs) {
        this.batchSize = batchSize;
        this.batchTimeoutMs = batchTimeoutMs;
        this.queue = new LinkedBlockingQueue<>();
        this.running = true;
    }
    
    /**
     * Add an item to the batch queue
     */
    public boolean add(T item) {
        if (!running) {
            log.warn("Batch processor is not running, cannot add item");
            return false;
        }
        
        try {
            boolean added = queue.offer(item, 100, TimeUnit.MILLISECONDS);
            if (!added) {
                log.warn("Failed to add item to batch queue (timeout)");
            }
            return added;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while adding item to batch queue");
            return false;
        }
    }
    
    /**
     * Get next batch of items
     * @return List of items, or empty list if no items available
     */
    public List<T> getNextBatch() {
        List<T> batch = new ArrayList<>();
        
        try {
            // Wait for first item
            T firstItem = queue.poll(batchTimeoutMs, TimeUnit.MILLISECONDS);
            if (firstItem != null) {
                batch.add(firstItem);
                
                // Collect additional items up to batch size
                while (batch.size() < batchSize) {
                    T item = queue.poll(10, TimeUnit.MILLISECONDS); // Short timeout for additional items
                    if (item != null) {
                        batch.add(item);
                    } else {
                        break; // No more items available
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while getting batch");
        }
        
        if (!batch.isEmpty()) {
            log.debug("Created batch with {} items", batch.size());
        }
        
        return batch;
    }
    
    /**
     * Get all available items (non-blocking)
     */
    public List<T> getAllAvailable() {
        List<T> batch = new ArrayList<>();
        
        T item;
        while ((item = queue.poll()) != null && batch.size() < batchSize) {
            batch.add(item);
        }
        
        if (!batch.isEmpty()) {
            log.debug("Retrieved {} available items", batch.size());
        }
        
        return batch;
    }
    
    /**
     * Check if batch is ready (has enough items or timeout reached)
     */
    public boolean isBatchReady() {
        return queue.size() >= batchSize;
    }
    
    /**
     * Get current queue size
     */
    public int getQueueSize() {
        return queue.size();
    }
    
    /**
     * Stop the batch processor
     */
    public void stop() {
        running = false;
        log.info("Batch processor stopped");
    }
    
    /**
     * Check if processor is running
     */
    public boolean isRunning() {
        return running;
    }
    
    /**
     * Clear all items from the queue
     */
    public void clear() {
        queue.clear();
        log.debug("Batch queue cleared");
    }
    
    public int getBatchSize() {
        return batchSize;
    }
    
    public long getBatchTimeoutMs() {
        return batchTimeoutMs;
    }
}
