package com.example.kafka.connect.http.sink;

import com.example.kafka.connect.http.sink.config.HttpSinkConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * HTTP Sink Connector for Apache Kafka Connect
 */
public class HttpSinkConnector extends SinkConnector {
    
    private static final Logger log = LoggerFactory.getLogger(HttpSinkConnector.class);
    
    private HttpSinkConfig config;
    private Map<String, String> configProperties;
    
    @Override
    public String version() {
        return "1.0.0";
    }
    
    @Override
    public void start(Map<String, String> props) {
        log.info("Starting HTTP Sink Connector");
        
        try {
            this.configProperties = new HashMap<>(props);
            this.config = new HttpSinkConfig(props);
            
            // Validate configuration
            validateConfiguration();
            
            log.info("HTTP Sink Connector started successfully");
            
        } catch (Exception e) {
            log.error("Failed to start HTTP Sink Connector", e);
            throw new ConnectException("Failed to start HTTP Sink Connector", e);
        }
    }
    
    @Override
    public Class<? extends Task> taskClass() {
        return HttpSinkTask.class;
    }
    
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        log.info("Creating {} task configurations", maxTasks);
        
        List<Map<String, String>> taskConfigs = new ArrayList<>();
        
        for (int i = 0; i < maxTasks; i++) {
            Map<String, String> taskConfig = new HashMap<>(configProperties);
            taskConfig.put("task.id", String.valueOf(i));
            taskConfigs.add(taskConfig);
        }
        
        return taskConfigs;
    }
    
    @Override
    public void stop() {
        log.info("Stopping HTTP Sink Connector");
        // Cleanup resources if needed
    }
    
    @Override
    public ConfigDef config() {
        return HttpSinkConfig.CONFIG_DEF;
    }
    
    private void validateConfiguration() {
        log.info("Validating HTTP Sink Connector configuration");
        
        // Validate required fields
        if (config.getUrl() == null || config.getUrl().trim().isEmpty()) {
            throw new ConnectException("HTTP URL is required");
        }
        
        // Validate HTTP method
        String httpMethod = config.getHttpMethod().toUpperCase();
        if (!isValidHttpMethod(httpMethod)) {
            throw new ConnectException("Invalid HTTP method: " + httpMethod + ". Must be GET, POST, PUT, DELETE, or PATCH");
        }
        
        // Validate content type
        String contentType = config.getContentType().toLowerCase();
        if (!isValidContentType(contentType)) {
            throw new ConnectException("Invalid content type: " + contentType + ". Must be json, xml, form-data, or binary");
        }
        
        // Validate batch settings
        if (config.getBatchSize() <= 0) {
            throw new ConnectException("Batch size must be greater than 0");
        }
        
        if (config.getBatchTimeoutMs() <= 0) {
            throw new ConnectException("Batch timeout must be greater than 0");
        }
        
        // Validate success status codes
        if (config.getSuccessStatusCodes() == null || config.getSuccessStatusCodes().trim().isEmpty()) {
            throw new ConnectException("Success status codes are required");
        }
        
        log.info("Configuration validation completed successfully");
    }
    
    private boolean isValidHttpMethod(String method) {
        return "GET".equals(method) || "POST".equals(method) || "PUT".equals(method) || 
               "DELETE".equals(method) || "PATCH".equals(method);
    }
    
    private boolean isValidContentType(String contentType) {
        return "json".equals(contentType) || "xml".equals(contentType) || 
               "form-data".equals(contentType) || "binary".equals(contentType);
    }
    
    public HttpSinkConfig getConfig() {
        return config;
    }
}
