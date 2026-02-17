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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * HTTP SSE (Server-Sent Events) Source Task - listens to SSE streams
 */
public class HttpSseSourceTask extends HttpSourceTask {
    
    @Override
    public String version() {
        return "1.0.0";
    }
    
    private static final Logger log = LoggerFactory.getLogger(HttpSseSourceTask.class);
    
    private ScheduledExecutorService scheduler;
    private AtomicBoolean running;
    private AtomicBoolean connected;
    private AtomicInteger reconnectAttempts;
    private CloseableHttpClient httpClient;
    private Thread sseThread;
    
    @Override
    protected void initializeTask() {
        log.info("Initializing HTTP SSE Source Task");
        
        this.running = new AtomicBoolean(true);
        this.connected = new AtomicBoolean(false);
        this.reconnectAttempts = new AtomicInteger(0);
        this.httpClient = connectionManager.getHttpClient();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "http-sse-reconnect");
            thread.setDaemon(true);
            return thread;
        });
        
        // Start SSE connection
        startSseConnection();
        
        log.info("HTTP SSE Source Task initialized successfully");
    }
    
    private void startSseConnection() {
        sseThread = new Thread(this::connectToSse, "http-sse-listener");
        sseThread.setDaemon(true);
        sseThread.start();
    }
    
    private void connectToSse() {
        while (running.get()) {
            try {
                if (connectToSseStream()) {
                    connected.set(true);
                    reconnectAttempts.set(0);
                    log.info("Successfully connected to SSE stream");
                    
                    // Keep connection alive
                    while (running.get() && connected.get()) {
                        Thread.sleep(1000);
                    }
                }
            } catch (Exception e) {
                log.error("Error in SSE connection", e);
                connected.set(false);
            }
            
            // Reconnect logic
            if (running.get()) {
                scheduleReconnect();
            }
        }
    }
    
    private boolean connectToSseStream() {
        // Check rate limit
        if (!checkRateLimit()) {
            log.debug("Rate limit exceeded, skipping SSE connection");
            return false;
        }
        
        HttpGet httpGet = new HttpGet(config.getUrl());
        
        // Add authentication headers
        for (Header header : authManager.getAuthenticationHeaders()) {
            httpGet.addHeader(header);
        }
        
        // Add SSE-specific headers
        httpGet.addHeader("Accept", "text/event-stream");
        httpGet.addHeader("Cache-Control", "no-cache");
        httpGet.addHeader("Connection", "keep-alive");
        
        try (CloseableHttpResponse response = httpClient.execute(httpGet)) {
            int statusCode = response.getCode();
            
            if (statusCode >= 200 && statusCode < 300) {
                // Success - start reading SSE stream
                processSseStream(response);
                return true;
            } else {
                log.warn("SSE connection failed with status: {}", statusCode);
                return false;
            }
            
        } catch (IOException e) {
            log.error("Error connecting to SSE stream", e);
            return false;
        }
    }
    
    private void processSseStream(CloseableHttpResponse response) throws IOException {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(response.getEntity().getContent()))) {
            
            String line;
            StringBuilder eventData = new StringBuilder();
            String eventType = "message"; // Default event type
            String eventId = null;
            
            while (running.get() && (line = reader.readLine()) != null) {
                line = line.trim();
                
                if (line.isEmpty()) {
                    // Empty line indicates end of event
                    if (eventData.length() > 0) {
                        processSseEvent(eventType, eventId, eventData.toString());
                        eventData.setLength(0);
                        eventType = "message";
                        eventId = null;
                    }
                } else if (line.startsWith("data:")) {
                    // Event data
                    String data = line.substring(5).trim();
                    if (eventData.length() > 0) {
                        eventData.append("\n");
                    }
                    eventData.append(data);
                } else if (line.startsWith("event:")) {
                    // Event type
                    eventType = line.substring(6).trim();
                } else if (line.startsWith("id:")) {
                    // Event ID
                    eventId = line.substring(3).trim();
                } else if (line.startsWith("retry:")) {
                    // Retry interval
                    try {
                        int retryMs = Integer.parseInt(line.substring(6).trim());
                        log.debug("SSE retry interval: {}ms", retryMs);
                    } catch (NumberFormatException e) {
                        log.warn("Invalid retry interval: {}", line);
                    }
                }
                // Ignore other SSE fields
            }
            
            // Process any remaining event data
            if (eventData.length() > 0) {
                processSseEvent(eventType, eventId, eventData.toString());
            }
            
        } catch (IOException e) {
            log.error("Error reading SSE stream", e);
            throw e;
        }
    }
    
    private void processSseEvent(String eventType, String eventId, String eventData) {
        if (eventData.isEmpty()) {
            return;
        }
        
        // Create record from SSE event
        SourceRecord record = createSourceRecord(
            eventData,
            "text/event-stream",
            200,
            Map.of(
                "event_type", eventType,
                "event_id", eventId != null ? eventId : "",
                "source", "sse"
            )
        );
        
        addRecord(record);
        log.debug("Processed SSE event: type={}, id={}, data_length={}", 
                eventType, eventId, eventData.length());
    }
    
    private void scheduleReconnect() {
        int attempts = reconnectAttempts.incrementAndGet();
        int maxAttempts = config.getSseMaxReconnectAttempts();
        
        if (attempts > maxAttempts) {
            log.error("Maximum SSE reconnection attempts ({}) exceeded", maxAttempts);
            return;
        }
        
        long backoffMs = calculateBackoffMs(attempts);
        log.info("Scheduling SSE reconnection attempt {} in {}ms", attempts, backoffMs);
        
        scheduler.schedule(() -> {
            if (running.get()) {
                log.info("Attempting SSE reconnection (attempt {})", attempts);
                connectToSse();
            }
        }, backoffMs, TimeUnit.MILLISECONDS);
    }
    
    private long calculateBackoffMs(int attempts) {
        long baseBackoffMs = config.getSseReconnectBackoffMs();
        return Math.min(baseBackoffMs * (long) Math.pow(2, attempts - 1), 30000); // Max 30 seconds
    }
    
    @Override
    protected void cleanupTask() {
        log.info("Cleaning up HTTP SSE Source Task");
        
        running.set(false);
        connected.set(false);
        
        if (sseThread != null) {
            sseThread.interrupt();
            try {
                sseThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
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
        
        log.info("HTTP SSE Source Task cleanup completed");
    }
    
    @Override
    public Map<String, Object> getTaskStatus() {
        Map<String, Object> status = super.getTaskStatus();
        status.put("task_type", "sse");
        status.put("connected", connected.get());
        status.put("reconnect_attempts", reconnectAttempts.get());
        status.put("max_reconnect_attempts", config.getSseMaxReconnectAttempts());
        status.put("reconnect_backoff_ms", config.getSseReconnectBackoffMs());
        status.put("running", running.get());
        return status;
    }
}
