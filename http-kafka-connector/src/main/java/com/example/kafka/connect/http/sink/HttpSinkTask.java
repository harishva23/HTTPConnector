package com.example.kafka.connect.http.sink;

import com.example.kafka.connect.http.common.AuthenticationManager;
import com.example.kafka.connect.http.common.BatchProcessor;
import com.example.kafka.connect.http.common.HttpConnectionManager;
import com.example.kafka.connect.http.common.RateLimiter;
import com.example.kafka.connect.http.sink.config.HttpSinkConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import org.apache.hc.client5.http.classic.methods.*;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * HTTP Sink Task - sends Kafka records to HTTP endpoints
 */
public class HttpSinkTask extends SinkTask {
    
    private static final Logger log = LoggerFactory.getLogger(HttpSinkTask.class);
    
    private HttpSinkConfig config;
    private HttpConnectionManager connectionManager;
    private AuthenticationManager authManager;
    private RateLimiter rateLimiter;
    private BatchProcessor<SinkRecord> batchProcessor;
    private ScheduledExecutorService scheduler;
    private AtomicBoolean running;
    private CloseableHttpClient httpClient;
    
    // Content processors
    private ObjectMapper jsonMapper;
    private XmlMapper xmlMapper;
    
    @Override
    public String version() {
        return "1.0.0";
    }
    
    @Override
    public void start(Map<String, String> props) {
        log.info("Starting HTTP Sink Task");
        
        try {
            this.config = new HttpSinkConfig(props);
            
            // Initialize components
            this.connectionManager = new HttpConnectionManager(config);
            this.authManager = new AuthenticationManager(config);
            this.rateLimiter = new RateLimiter(config.getRateLimit());
            this.batchProcessor = new BatchProcessor<>(config.getBatchSize(), config.getBatchTimeoutMs());
            this.running = new AtomicBoolean(true);
            this.httpClient = connectionManager.getHttpClient();
            
            // Initialize content processors
            this.jsonMapper = new ObjectMapper();
            this.xmlMapper = new XmlMapper();
            
            // Validate authentication
            if (!authManager.validateConfiguration()) {
                throw new RuntimeException("Invalid authentication configuration");
            }
            
            // Start batch processing
            startBatchProcessing();
            
            log.info("HTTP Sink Task started successfully");
            
        } catch (Exception e) {
            log.error("Failed to start HTTP Sink Task", e);
            throw new RuntimeException("Failed to start HTTP Sink Task", e);
        }
    }
    
    private void startBatchProcessing() {
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "http-sink-batch-processor");
            thread.setDaemon(true);
            return thread;
        });
        
        // Process batches at regular intervals
        scheduler.scheduleAtFixedRate(() -> {
            if (running.get()) {
                try {
                    processBatch();
                } catch (Exception e) {
                    log.error("Error processing batch", e);
                }
            }
        }, 0, config.getBatchTimeoutMs(), TimeUnit.MILLISECONDS);
        
        log.info("Started batch processing with interval: {}ms", config.getBatchTimeoutMs());
    }
    
    @Override
    public void put(Collection<SinkRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        
        for (SinkRecord record : records) {
            if (!batchProcessor.add(record)) {
                log.warn("Failed to add record to batch processor");
            }
        }
        
        log.debug("Added {} records to batch processor", records.size());
    }
    
    private void processBatch() {
        List<SinkRecord> batch = batchProcessor.getAllAvailable();
        
        if (batch.isEmpty()) {
            return;
        }
        
        log.debug("Processing batch of {} records", batch.size());
        
        // Check rate limit
        if (!rateLimiter.acquire()) {
            log.debug("Rate limit exceeded, deferring batch processing");
            return;
        }

        batch = batch.stream()
        .filter(r -> r.value() != null)
        .toList();

        if (batch.isEmpty()) {
            log.debug("Batch contained only null-value records, skipping HTTP request");
            return;
        }
        
        try {
            sendBatchToHttp(batch);
        } catch (Exception e) {
            log.error("Error sending batch to HTTP endpoint", e);
            // In a production environment, you might want to implement retry logic here
        }
    }
    
    private void sendBatchToHttp(List<SinkRecord> batch) throws IOException {
        String httpMethod = config.getHttpMethod().toUpperCase();
        String contentType = config.getContentType().toLowerCase();
        
        // Create HTTP request based on method
        HttpUriRequestBase request = createHttpRequest(httpMethod, batch, contentType);
        
        // Add authentication headers
        for (Header header : authManager.getAuthenticationHeaders()) {
            request.addHeader(header);
        }
        
        // Add content type header
        request.addHeader("Content-Type", getContentTypeHeader(contentType));
        
        // Execute request
        try (CloseableHttpResponse response = httpClient.execute(request)) {
            int statusCode = response.getCode();
            
            if (isSuccessStatusCode(statusCode)) {
                log.debug("Successfully sent batch to HTTP endpoint, status: {}", statusCode);
            } else {
                log.warn("HTTP request failed with status: {}", statusCode);
                handleErrorResponse(statusCode, response);
            }
            
        } catch (IOException e) {
            log.error("Error executing HTTP request", e);
            throw e;
        }
    }
    
    private HttpUriRequestBase createHttpRequest(String method, List<SinkRecord> batch, String contentType) throws IOException {
        String url = config.getUrl();
        
        switch (method) {
            case "GET":
                return createGetRequest(url, batch, contentType);
            case "POST":
                return createPostRequest(url, batch, contentType);
            case "PUT":
                return createPutRequest(url, batch, contentType);
            case "DELETE":
                return createDeleteRequest(url, batch, contentType);
            case "PATCH":
                return createPatchRequest(url, batch, contentType);
            default:
                throw new IllegalArgumentException("Unsupported HTTP method: " + method);
        }
    }
    
    private HttpGet createGetRequest(String url, List<SinkRecord> batch, String contentType) {
        // For GET requests, we might add query parameters or use a different approach
        String queryParams = buildQueryParams(batch, contentType);
        String fullUrl = queryParams.isEmpty() ? url : url + "?" + queryParams;
        return new HttpGet(fullUrl);
    }
    
    private HttpPost createPostRequest(String url, List<SinkRecord> batch, String contentType) throws IOException {
        HttpPost post = new HttpPost(url);
        String body = buildRequestBody(batch, contentType);
        post.setEntity(new StringEntity(body, getContentType(contentType)));
        return post;
    }
    
    private HttpPut createPutRequest(String url, List<SinkRecord> batch, String contentType) throws IOException {
        HttpPut put = new HttpPut(url);
        String body = buildRequestBody(batch, contentType);
        put.setEntity(new StringEntity(body, getContentType(contentType)));
        return put;
    }
    
    private HttpDelete createDeleteRequest(String url, List<SinkRecord> batch, String contentType) {
        // For DELETE requests, we might add query parameters
        String queryParams = buildQueryParams(batch, contentType);
        String fullUrl = queryParams.isEmpty() ? url : url + "?" + queryParams;
        return new HttpDelete(fullUrl);
    }
    
    private HttpPatch createPatchRequest(String url, List<SinkRecord> batch, String contentType) throws IOException {
        HttpPatch patch = new HttpPatch(url);
        String body = buildRequestBody(batch, contentType);
        patch.setEntity(new StringEntity(body, getContentType(contentType)));
        return patch;
    }
    
    private String buildRequestBody(List<SinkRecord> batch, String contentType) throws IOException {
        switch (contentType) {
            case "json":
                return buildJsonBody(batch);
            case "xml":
                return buildXmlBody(batch);
            case "form-data":
                return buildFormDataBody(batch);
            case "binary":
                return buildBinaryBody(batch);
            default:
                throw new IllegalArgumentException("Unsupported content type: " + contentType);
        }
    }
    
    private String buildJsonBody(List<SinkRecord> batch) throws IOException {
        if (batch.size() == 1) {
            return jsonMapper.writeValueAsString(batch.get(0).value());
        } else {
            return jsonMapper.writeValueAsString(batch.stream()
                .map(SinkRecord::value)
                .toList());
        }
    }
    
    private String buildXmlBody(List<SinkRecord> batch) throws IOException {
        if (batch.size() == 1) {
            return xmlMapper.writeValueAsString(batch.get(0).value());
        } else {
            // For multiple records, wrap in a root element
            Map<String, Object> wrapper = Map.of("records", batch.stream()
                .map(SinkRecord::value)
                .toList());
            return xmlMapper.writeValueAsString(wrapper);
        }
    }
    
    private String buildFormDataBody(List<SinkRecord> batch) throws IOException {
        String fieldName = config.getFormDataField();
        if (batch.size() == 1) {
            return fieldName + "=" + jsonMapper.writeValueAsString(batch.get(0).value());
        } else {
            return fieldName + "=" + jsonMapper.writeValueAsString(batch.stream()
                .map(SinkRecord::value)
                .toList());
        }
    }
    
    private String buildBinaryBody(List<SinkRecord> batch) throws IOException {
        // For binary content, we'll encode as base64
        if (batch.size() == 1) {
            Object value = batch.get(0).value();
            if (value instanceof byte[]) {
                return java.util.Base64.getEncoder().encodeToString((byte[]) value);
            } else {
                return java.util.Base64.getEncoder().encodeToString(value.toString().getBytes());
            }
        } else {
            // For multiple binary records, encode each one
            List<String> encodedRecords = batch.stream()
                .map(record -> {
                    Object value = record.value();
                    if (value instanceof byte[]) {
                        return java.util.Base64.getEncoder().encodeToString((byte[]) value);
                    } else {
                        return java.util.Base64.getEncoder().encodeToString(value.toString().getBytes());
                    }
                })
                .toList();
            return jsonMapper.writeValueAsString(encodedRecords);
        }
    }
    
    private String buildQueryParams(List<SinkRecord> batch, String contentType) {
        // For GET/DELETE requests, we might add query parameters
        // This is a simplified implementation
        return "";
    }
    
    private String getContentTypeHeader(String contentType) {
        switch (contentType) {
            case "json":
                return "application/json";
            case "xml":
                return "application/xml";
            case "form-data":
                return "application/x-www-form-urlencoded";
            case "binary":
                return "application/octet-stream";
            default:
                return "application/json";
        }
    }
    
    private ContentType getContentType(String contentType) {
        switch (contentType) {
            case "json":
                return ContentType.APPLICATION_JSON;
            case "xml":
                return ContentType.APPLICATION_XML;
            case "form-data":
                return ContentType.APPLICATION_FORM_URLENCODED;
            case "binary":
                return ContentType.APPLICATION_OCTET_STREAM;
            default:
                return ContentType.APPLICATION_JSON;
        }
    }
    
    private boolean isSuccessStatusCode(int statusCode) {
        String[] successCodes = config.getSuccessStatusCodes().split(",");
        return Arrays.stream(successCodes)
            .map(String::trim)
            .mapToInt(Integer::parseInt)
            .anyMatch(code -> code == statusCode);
    }
    
    private void handleErrorResponse(int statusCode, CloseableHttpResponse response) {
        log.warn("HTTP request failed with status code: {}", statusCode);
        
        // Log response body if available
        try {
            String responseBody = EntityUtils.toString(response.getEntity());
            if (responseBody != null && !responseBody.isEmpty()) {
                log.debug("Error response body: {}", responseBody);
            }
        } catch (Exception e) {
            log.debug("Could not read error response body", e);
        }
    }
    
    @Override
    public void stop() {
        log.info("Stopping HTTP Sink Task");
        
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
        
        if (connectionManager != null) {
            connectionManager.close();
        }
        
        log.info("HTTP Sink Task stopped");
    }
    
    public Map<String, Object> getTaskStatus() {
        Map<String, Object> status = new java.util.HashMap<>();
        status.put("task_type", "sink");
        status.put("http_method", config.getHttpMethod());
        status.put("content_type", config.getContentType());
        status.put("batch_size", batchProcessor.getBatchSize());
        status.put("batch_timeout_ms", batchProcessor.getBatchTimeoutMs());
        status.put("queue_size", batchProcessor.getQueueSize());
        status.put("rate_limit", rateLimiter.getMaxTokens());
        status.put("available_tokens", rateLimiter.getAvailableTokens());
        status.put("active_connections", connectionManager.getActiveConnections());
        status.put("max_connections", connectionManager.getMaxConnections());
        status.put("running", running.get());
        return status;
    }
}
