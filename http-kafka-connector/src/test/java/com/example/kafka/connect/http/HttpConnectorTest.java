package com.example.kafka.connect.http;

import com.example.kafka.connect.http.config.HttpConnectorConfig;
import com.example.kafka.connect.http.source.config.HttpSourceConfig;
import com.example.kafka.connect.http.sink.config.HttpSinkConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Basic tests for HTTP Connector configuration
 */
public class HttpConnectorTest {
    
    private Map<String, String> sourceProps;
    private Map<String, String> sinkProps;
    
    @BeforeEach
    void setUp() {
        // Source connector properties
        sourceProps = new HashMap<>();
        sourceProps.put("http.url", "https://api.example.com/data");
        sourceProps.put("http.source.type", "polling");
        sourceProps.put("topics", "test-topic");
        sourceProps.put("http.auth.type", "none");
        sourceProps.put("http.poll.interval.ms", "5000");
        sourceProps.put("http.batch.size", "100");
        sourceProps.put("http.batch.timeout.ms", "5000");
        sourceProps.put("http.rate.limit.requests.per.second", "100");
        
        // Sink connector properties
        sinkProps = new HashMap<>();
        sinkProps.put("http.url", "https://api.example.com/webhook");
        sinkProps.put("http.method", "POST");
        sinkProps.put("http.sink.content.type", "json");
        sinkProps.put("http.auth.type", "none");
        sinkProps.put("http.sink.batch.size", "100");
        sinkProps.put("http.sink.batch.timeout.ms", "5000");
        sinkProps.put("http.success.status.codes", "200,201,202,204");
        sinkProps.put("topics", "test-topic"); // Required by base config
    }
    
    @Test
    void testSourceConfigCreation() {
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertNotNull(config);
        assertEquals("https://api.example.com/data", config.getUrl());
        assertEquals("polling", config.getSourceType());
        assertEquals("test-topic", config.getTopics());
        assertEquals("none", config.getAuthType());
        assertEquals(5000, config.getPollIntervalMs());
        assertEquals(100, config.getBatchSize());
        assertEquals(100, config.getRateLimit());
    }
    
    @Test
    void testSinkConfigCreation() {
        HttpSinkConfig config = new HttpSinkConfig(sinkProps);
        
        assertNotNull(config);
        assertEquals("https://api.example.com/webhook", config.getUrl());
        assertEquals("POST", config.getHttpMethod());
        assertEquals("json", config.getContentType());
        assertEquals("none", config.getAuthType());
        assertEquals(100, config.getBatchSize());
        assertEquals("200,201,202,204", config.getSuccessStatusCodes());
    }
    
    @Test
    void testJwtAuthentication() {
        sourceProps.put("http.auth.type", "jwt");
        sourceProps.put("http.auth.jwt.token", "test-jwt-token");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertEquals("jwt", config.getAuthType());
        assertEquals("test-jwt-token", config.getJwtToken());
    }
    
    @Test
    void testBasicAuthentication() {
        sourceProps.put("http.auth.type", "basic");
        sourceProps.put("http.auth.username", "testuser");
        sourceProps.put("http.auth.password", "testpass");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertEquals("basic", config.getAuthType());
        assertEquals("testuser", config.getUsername());
        assertEquals("testpass", config.getPassword());
    }
    
    @Test
    void testSslConfiguration() {
        sourceProps.put("http.ssl.enabled", "true");
        sourceProps.put("http.ssl.tls.mode", "one-way");
        sourceProps.put("http.ssl.ca.certificate.content", "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertTrue(config.isSslEnabled());
        assertEquals("one-way", config.getTlsMode());
        assertNotNull(config.getCaCertificatePem());
    }
    
    @Test
    void testCustomHeaders() {
        sourceProps.put("http.headers", "User-Agent:MyApp/1.0,X-Custom-Header:test-value");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertEquals("User-Agent:MyApp/1.0,X-Custom-Header:test-value", config.getCustomHeaders());
    }
    
    @Test
    void testSseConfiguration() {
        sourceProps.put("http.source.type", "sse");
        sourceProps.put("http.sse.reconnect.enabled", "true");
        sourceProps.put("http.sse.reconnect.backoff.ms", "10000");
        sourceProps.put("http.sse.max.reconnect.attempts", "5");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertEquals("sse", config.getSourceType());
        assertTrue(config.isSseReconnectEnabled());
        assertEquals(10000, config.getSseReconnectBackoffMs());
        assertEquals(5, config.getSseMaxReconnectAttempts());
    }
    
    @Test
    void testDeduplicationConfiguration() {
        sourceProps.put("http.deduplication.enabled", "true");
        sourceProps.put("http.etag.header", "Custom-ETag");
        sourceProps.put("http.last.modified.header", "Custom-Last-Modified");
        
        HttpSourceConfig config = new HttpSourceConfig(sourceProps);
        
        assertTrue(config.isDeduplicationEnabled());
        assertEquals("Custom-ETag", config.getEtagHeader());
        assertEquals("Custom-Last-Modified", config.getLastModifiedHeader());
    }
    
    @Test
    void testSinkContentTypes() {
        // Test JSON
        sinkProps.put("http.sink.content.type", "json");
        HttpSinkConfig config1 = new HttpSinkConfig(sinkProps);
        assertEquals("json", config1.getContentType());
        
        // Test XML
        sinkProps.put("http.sink.content.type", "xml");
        HttpSinkConfig config2 = new HttpSinkConfig(sinkProps);
        assertEquals("xml", config2.getContentType());
        
        // Test form-data
        sinkProps.put("http.sink.content.type", "form-data");
        sinkProps.put("http.form.data.field", "payload");
        HttpSinkConfig config3 = new HttpSinkConfig(sinkProps);
        assertEquals("form-data", config3.getContentType());
        assertEquals("payload", config3.getFormDataField());
        
        // Test binary
        sinkProps.put("http.sink.content.type", "binary");
        sinkProps.put("http.binary.encoding", "hex");
        HttpSinkConfig config4 = new HttpSinkConfig(sinkProps);
        assertEquals("binary", config4.getContentType());
        assertEquals("hex", config4.getBinaryEncoding());
    }
    
    @Test
    void testSinkHttpMethods() {
        String[] methods = {"GET", "POST", "PUT", "DELETE", "PATCH"};
        
        for (String method : methods) {
            sinkProps.put("http.method", method);
            HttpSinkConfig config = new HttpSinkConfig(sinkProps);
            assertEquals(method, config.getHttpMethod());
        }
    }
}
