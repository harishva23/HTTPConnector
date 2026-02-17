package com.example.kafka.connect.http.source;

import com.example.kafka.connect.http.common.AuthenticationManager;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * HTTP Polling Source Task - polls HTTP endpoints at configured intervals
 */
public class HttpPollingSourceTask extends HttpSourceTask {
    
    @Override
    public String version() {
        return "1.0.0";
    }
    
    private static final Logger log = LoggerFactory.getLogger(HttpPollingSourceTask.class);
    
    private ScheduledExecutorService scheduler;
    private AtomicBoolean running;
    private String lastEtag;
    private String lastModified;
    private CloseableHttpClient httpClient;
    
    @Override
    protected void initializeTask() {
        log.info("Initializing HTTP Polling Source Task");
        
        this.running = new AtomicBoolean(true);
        this.httpClient = connectionManager.getHttpClient();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "http-polling-task");
            thread.setDaemon(true);
            return thread;
        });
        
        // Start polling
        startPolling();
        
        log.info("HTTP Polling Source Task initialized successfully");
    }
    
    private void startPolling() {
        long pollIntervalMs = config.getPollIntervalMs();
        
        scheduler.scheduleAtFixedRate(() -> {
            if (running.get()) {
                try {
                    pollHttpEndpoint();
                } catch (Exception e) {
                    log.error("Error during HTTP polling", e);
                }
            }
        }, 0, pollIntervalMs, TimeUnit.MILLISECONDS);
        
        log.info("Started HTTP polling with interval: {}ms", pollIntervalMs);
    }
    
    private void pollHttpEndpoint() {
        // Check rate limit
        if (!checkRateLimit()) {
            log.debug("Rate limit exceeded, skipping poll");
            return;
        }
        
        HttpGet httpGet = new HttpGet(config.getUrl());
        
        // Add authentication headers
        for (Header header : authManager.getAuthenticationHeaders()) {
            httpGet.addHeader(header);
        }
        
        // Add conditional headers for duplicate prevention
        if (config.isDeduplicationEnabled()) {
            addConditionalHeaders(httpGet);
        }
        
        try (CloseableHttpResponse response = httpClient.execute(httpGet)) {
            int statusCode = response.getCode();
            
            if (statusCode == 304) {
                // Not Modified - no new data
                log.debug("HTTP 304 - No new data available");
                return;
            }
            
            if (statusCode >= 200 && statusCode < 300) {
                // Success - process response
                String content = EntityUtils.toString(response.getEntity());
                String contentType = getContentType(response);
                
                // Update conditional headers for next request
                updateConditionalHeaders(response);
                
                // Create and add record
                SourceRecord record = createSourceRecord(content, contentType, statusCode, extractHeaders(response));
                addRecord(record);
                
                log.debug("Successfully polled HTTP endpoint, status: {}", statusCode);
                
            } else {
                log.warn("HTTP request failed with status: {}", statusCode);
            }
            
        } catch (IOException | org.apache.hc.core5.http.ParseException e) {
            log.error("Error executing HTTP request", e);
        }
    }
    
    private void addConditionalHeaders(HttpGet httpGet) {
        if (lastEtag != null) {
            httpGet.addHeader("If-None-Match", lastEtag);
            log.debug("Added If-None-Match header: {}", lastEtag);
        }
        
        if (lastModified != null) {
            httpGet.addHeader("If-Modified-Since", lastModified);
            log.debug("Added If-Modified-Since header: {}", lastModified);
        }
    }
    
    private void updateConditionalHeaders(CloseableHttpResponse response) {
        if (!config.isDeduplicationEnabled()) {
            return;
        }
        
        // Update ETag
        Header etagHeader = response.getFirstHeader(config.getEtagHeader());
        if (etagHeader != null) {
            lastEtag = etagHeader.getValue();
            log.debug("Updated ETag: {}", lastEtag);
        }
        
        // Update Last-Modified
        Header lastModifiedHeader = response.getFirstHeader(config.getLastModifiedHeader());
        if (lastModifiedHeader != null) {
            lastModified = lastModifiedHeader.getValue();
            log.debug("Updated Last-Modified: {}", lastModified);
        }
    }
    
    private String getContentType(CloseableHttpResponse response) {
        Header contentTypeHeader = response.getFirstHeader("Content-Type");
        if (contentTypeHeader != null) {
            String contentType = contentTypeHeader.getValue();
            // Extract MIME type (remove charset if present)
            if (contentType.contains(";")) {
                contentType = contentType.split(";")[0].trim();
            }
            return contentType;
        }
        return "application/octet-stream";
    }
    
    private Map<String, String> extractHeaders(CloseableHttpResponse response) {
        Map<String, String> headers = new java.util.HashMap<>();
        for (Header header : response.getHeaders()) {
            headers.put(header.getName(), header.getValue());
        }
        return headers;
    }
    
    @Override
    protected void cleanupTask() {
        log.info("Cleaning up HTTP Polling Source Task");
        
        running.set(false);
        
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        log.info("HTTP Polling Source Task cleanup completed");
    }
    
    @Override
    public Map<String, Object> getTaskStatus() {
        Map<String, Object> status = super.getTaskStatus();
        status.put("task_type", "polling");
        status.put("poll_interval_ms", config.getPollIntervalMs());
        status.put("deduplication_enabled", config.isDeduplicationEnabled());
        status.put("last_etag", lastEtag);
        status.put("last_modified", lastModified);
        status.put("running", running.get());
        return status;
    }
}
