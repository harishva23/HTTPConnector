package com.example.kafka.connect.http;

import com.example.kafka.connect.http.source.HttpSourceConnector;
import com.example.kafka.connect.http.sink.HttpSinkConnector;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Main HTTP Connector class that delegates to either Source or Sink connector
 * based on the connector type configuration.
 */
public class HttpConnector {
    
    private static final Logger log = LoggerFactory.getLogger(HttpConnector.class);
    
    private final HttpSourceConnector sourceConnector;
    private final HttpSinkConnector sinkConnector;
    
    public HttpConnector() {
        this.sourceConnector = new HttpSourceConnector();
        this.sinkConnector = new HttpSinkConnector();
    }
    
    public String version() {
        return "1.0.0";
    }
    
    public void start(Map<String, String> props) {
        log.info("Starting HTTP Connector with configuration: {}", props);
        
        String connectorType = props.getOrDefault("connector.type", "source");
        
        try {
            if ("source".equalsIgnoreCase(connectorType)) {
                log.info("Starting HTTP Source Connector");
                sourceConnector.start(props);
            } else if ("sink".equalsIgnoreCase(connectorType)) {
                log.info("Starting HTTP Sink Connector");
                sinkConnector.start(props);
            } else {
                throw new ConnectException("Invalid connector type: " + connectorType + ". Must be 'source' or 'sink'");
            }
        } catch (Exception e) {
            log.error("Failed to start HTTP connector", e);
            throw new ConnectException("Failed to start HTTP connector", e);
        }
    }
    
    public void stop() {
        log.info("Stopping HTTP Connector");
        
        // Stop connectors
        
        try {
            sourceConnector.stop();
        } catch (Exception e) {
            log.error("Error stopping source connector", e);
        }
        
        try {
            sinkConnector.stop();
        } catch (Exception e) {
            log.error("Error stopping sink connector", e);
        }
    }
    
    public Class<? extends Task> taskClass() {
        // This method is not used in the main connector class
        // The actual task class is determined by the specific connector type
        return null;
    }
}
