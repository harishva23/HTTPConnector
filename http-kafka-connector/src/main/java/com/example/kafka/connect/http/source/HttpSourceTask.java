package com.example.kafka.connect.http.source;

import com.example.kafka.connect.http.common.AuthenticationManager;
import com.example.kafka.connect.http.common.BatchProcessor;
import com.example.kafka.connect.http.common.HttpConnectionManager;
import com.example.kafka.connect.http.common.RateLimiter;
import com.example.kafka.connect.http.source.config.HttpSourceConfig;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Base class for HTTP Source Tasks
 */
public abstract class HttpSourceTask extends SourceTask {
    
    protected static final Logger log = LoggerFactory.getLogger(HttpSourceTask.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    
    protected HttpSourceConfig config;
    protected HttpConnectionManager connectionManager;
    protected AuthenticationManager authManager;
    protected RateLimiter rateLimiter;
    protected BatchProcessor<SourceRecord> batchProcessor;
    
    // Schema for Kafka records
    protected static final Schema VALUE_SCHEMA = SchemaBuilder.struct()
        .field("url", Schema.STRING_SCHEMA)
        .field("content", Schema.STRING_SCHEMA)
        .field("content_type", Schema.STRING_SCHEMA)
        .field("timestamp", Schema.INT64_SCHEMA)
        .field("headers", Schema.STRING_SCHEMA)
        .field("status_code", Schema.INT32_SCHEMA)
        .build();
    
    @Override
    public void start(Map<String, String> props) {
        log.info("Starting HTTP Source Task");
        
        try {
            this.config = new HttpSourceConfig(props);
            
            // Initialize components
            this.connectionManager = new HttpConnectionManager(config);
            this.authManager = new AuthenticationManager(config);
            this.rateLimiter = new RateLimiter(config.getRateLimit());
            this.batchProcessor = new BatchProcessor<>(config.getBatchSize(), config.getBatchTimeoutMs());
            
            // Validate authentication
            if (!authManager.validateConfiguration()) {
                throw new RuntimeException("Invalid authentication configuration");
            }
            
            // Initialize task-specific components
            initializeTask();
            
            log.info("HTTP Source Task started successfully");
            
        } catch (Exception e) {
            log.error("Failed to start HTTP Source Task", e);
            throw new RuntimeException("Failed to start HTTP Source Task", e);
        }
    }
    
    @Override
    public void stop() {
        log.info("Stopping HTTP Source Task");
        
        if (batchProcessor != null) {
            batchProcessor.stop();
        }
        
        if (connectionManager != null) {
            connectionManager.close();
        }
        
        cleanupTask();
    }
    
    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        // Get batch of records
        List<SourceRecord> batch = batchProcessor.getNextBatch();
        
        if (!batch.isEmpty()) {
            log.debug("Polled {} records", batch.size());
        }
        
        return batch;
    }
    
    /**
     * Create a SourceRecord from HTTP response data
     */
    protected SourceRecord createSourceRecord(String content, String contentType, int statusCode, Map<String, String> headers) {
        long timestamp = System.currentTimeMillis();
        
        // Create value
        Schema valueSchema = null;
        Object value;
        try {
            value = OBJECT_MAPPER.readValue(content, new TypeReference<Map<String, Object>>() {});
        } catch (JsonProcessingException e) {
            log.debug("Content is not a JSON object, using raw string value", e);
            value = content;
        }

        Headers recordHeaders = new ConnectHeaders();
        recordHeaders.addString("URL", config.getUrl());
        recordHeaders.addLong("Timestamp", timestamp);
        recordHeaders.addInt("Status_code", statusCode);
        if (headers != null) {
            headers.forEach(recordHeaders::addString);
        }
        
        return new SourceRecord(
            Collections.singletonMap("url", config.getUrl()),
            Collections.singletonMap("timestamp", timestamp),
            config.getTopics(),
            null,
            null,
            null,
            valueSchema,
            value,
            timestamp,
            recordHeaders
        );
    }
    
    /**
     * Add a record to the batch processor
     */
    protected void addRecord(SourceRecord record) {
        if (!batchProcessor.add(record)) {
            log.warn("Failed to add record to batch processor");
        }
    }
    
    /**
     * Check rate limit before making HTTP request
     */
    protected boolean checkRateLimit() {
        return rateLimiter.acquire();
    }
    
    /**
     * Check rate limit with timeout
     */
    protected boolean checkRateLimitWithTimeout(long timeoutMs) {
        return rateLimiter.acquireWithTimeout(timeoutMs);
    }
    
    /**
     * Initialize task-specific components
     */
    protected abstract void initializeTask();
    
    /**
     * Cleanup task-specific resources
     */
    protected abstract void cleanupTask();
    
    /**
     * Get task-specific status information
     */
    public Map<String, Object> getTaskStatus() {
        Map<String, Object> status = new java.util.HashMap<>();
        status.put("batch_size", batchProcessor.getBatchSize());
        status.put("batch_timeout_ms", batchProcessor.getBatchTimeoutMs());
        status.put("queue_size", batchProcessor.getQueueSize());
        status.put("rate_limit", rateLimiter.getMaxTokens());
        status.put("available_tokens", rateLimiter.getAvailableTokens());
        status.put("active_connections", connectionManager.getActiveConnections());
        status.put("max_connections", connectionManager.getMaxConnections());
        return status;
    }
}
