package com.example.kafka.connect.http.source;

import com.example.kafka.connect.http.source.config.HttpSourceConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * HTTP Source Connector for Apache Kafka Connect
 */
public class HttpSourceConnector extends SourceConnector {
    
    private static final Logger log = LoggerFactory.getLogger(HttpSourceConnector.class);
    
    private HttpSourceConfig config;
    private Map<String, String> configProperties;
    
    @Override
    public String version() {
        return "1.0.0";
    }
    
    @Override
    public void start(Map<String, String> props) {
        log.info("Starting HTTP Source Connector");
        
        try {
            this.configProperties = new HashMap<>(props);
            this.config = new HttpSourceConfig(props);
            
            // Validate configuration
            validateConfiguration();
            
            log.info("HTTP Source Connector started successfully");
            
        } catch (Exception e) {
            log.error("Failed to start HTTP Source Connector", e);
            throw new ConnectException("Failed to start HTTP Source Connector", e);
        }
    }
    
    @Override
    public Class<? extends Task> taskClass() {
        String sourceType = config.getSourceType().toLowerCase();
        
        switch (sourceType) {
            case "polling":
                return HttpPollingSourceTask.class;
            case "sse":
                return HttpSseSourceTask.class;
            default:
                throw new ConnectException("Unknown source type: " + sourceType);
        }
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
        log.info("Stopping HTTP Source Connector");
        // Cleanup resources if needed
    }
    
    @Override
    public ConfigDef config() {
        return HttpSourceConfig.CONFIG_DEF;
    }
    
    private void validateConfiguration() {
        log.info("Validating HTTP Source Connector configuration");
        
        // Validate required fields
        if (config.getUrl() == null || config.getUrl().trim().isEmpty()) {
            throw new ConnectException("HTTP URL is required");
        }
        
        if (config.getTopics() == null || config.getTopics().trim().isEmpty()) {
            throw new ConnectException("Kafka topics are required");
        }
        
        // Validate source type
        String sourceType = config.getSourceType().toLowerCase();
        if (!"polling".equals(sourceType) && !"sse".equals(sourceType)) {
            throw new ConnectException("Invalid source type: " + sourceType + ". Must be 'polling' or 'sse'");
        }
        
        // Validate polling interval for polling source
        if ("polling".equals(sourceType) && config.getPollIntervalMs() <= 0) {
            throw new ConnectException("Poll interval must be greater than 0");
        }
        
        // Validate batch settings
        if (config.getBatchSize() <= 0) {
            throw new ConnectException("Batch size must be greater than 0");
        }
        
        if (config.getBatchTimeoutMs() <= 0) {
            throw new ConnectException("Batch timeout must be greater than 0");
        }
        
        log.info("Configuration validation completed successfully");
    }
    
    public HttpSourceConfig getConfig() {
        return config;
    }
}
