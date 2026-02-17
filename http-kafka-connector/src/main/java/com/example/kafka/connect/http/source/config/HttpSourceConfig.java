package com.example.kafka.connect.http.source.config;

import com.example.kafka.connect.http.config.HttpConnectorConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Importance;

import java.util.Map;

/**
 * Configuration class for HTTP Source Connector
 */
public class HttpSourceConfig extends HttpConnectorConfig {
    
    // Source-specific Configuration Keys
    public static final String SOURCE_TYPE_CONFIG = "http.source.type";
    public static final String SOURCE_TYPE_DOC = "Source type: polling or sse";
    
    public static final String POLL_INTERVAL_MS_CONFIG = "http.poll.interval.ms";
    public static final String POLL_INTERVAL_MS_DOC = "Polling interval in milliseconds";
    
    public static final String TOPIC_DOC = "Kafka topics to write data to";
    
    public static final String BATCH_SIZE_CONFIG = "http.batch.size";
    public static final String BATCH_SIZE_DOC = "Batch size for processing records";
    
    public static final String BATCH_TIMEOUT_MS_CONFIG = "http.batch.timeout.ms";
    public static final String BATCH_TIMEOUT_MS_DOC = "Batch timeout in milliseconds";
    
    public static final String DEDUPLICATION_ENABLED_CONFIG = "http.deduplication.enabled";
    public static final String DEDUPLICATION_ENABLED_DOC = "Enable duplicate prevention using ETags/Last-Modified";
    
    public static final String ETAG_HEADER_CONFIG = "http.etag.header";
    public static final String ETAG_HEADER_DOC = "Custom ETag header name (default: ETag)";
    
    public static final String LAST_MODIFIED_HEADER_CONFIG = "http.last.modified.header";
    public static final String LAST_MODIFIED_HEADER_DOC = "Custom Last-Modified header name (default: Last-Modified)";
    
    public static final String SSE_RECONNECT_ENABLED_CONFIG = "http.sse.reconnect.enabled";
    public static final String SSE_RECONNECT_ENABLED_DOC = "Enable automatic reconnection for SSE";
    
    public static final String SSE_RECONNECT_BACKOFF_MS_CONFIG = "http.sse.reconnect.backoff.ms";
    public static final String SSE_RECONNECT_BACKOFF_MS_DOC = "Backoff time for SSE reconnection in milliseconds";
    
    public static final String SSE_MAX_RECONNECT_ATTEMPTS_CONFIG = "http.sse.max.reconnect.attempts";
    public static final String SSE_MAX_RECONNECT_ATTEMPTS_DOC = "Maximum SSE reconnection attempts";
    
    public static final String SOURCE_CONTENT_TYPE_CONFIG = "http.source.content.type";
    public static final String CONTENT_TYPE_DOC = "Expected content type: json, xml, text, binary";
    
    // Default Values
    public static final String SOURCE_TYPE_DEFAULT = "polling";
    public static final int POLL_INTERVAL_MS_DEFAULT = 5000;
    public static final int BATCH_SIZE_DEFAULT = 100;
    public static final int BATCH_TIMEOUT_MS_DEFAULT = 5000;
    public static final boolean DEDUPLICATION_ENABLED_DEFAULT = true;
    public static final String ETAG_HEADER_DEFAULT = "ETag";
    public static final String LAST_MODIFIED_HEADER_DEFAULT = "Last-Modified";
    public static final boolean SSE_RECONNECT_ENABLED_DEFAULT = true;
    public static final int SSE_RECONNECT_BACKOFF_MS_DEFAULT = 5000;
    public static final int SSE_MAX_RECONNECT_ATTEMPTS_DEFAULT = 10;
    public static final String CONTENT_TYPE_DEFAULT = "json";
    
    public static final ConfigDef CONFIG_DEF = HttpConnectorConfig.CONFIG_DEF
        .define(SOURCE_TYPE_CONFIG, Type.STRING, SOURCE_TYPE_DEFAULT, Importance.HIGH, SOURCE_TYPE_DOC)
        .define(POLL_INTERVAL_MS_CONFIG, Type.INT, POLL_INTERVAL_MS_DEFAULT, Importance.MEDIUM, POLL_INTERVAL_MS_DOC)

        .define(BATCH_SIZE_CONFIG, Type.INT, BATCH_SIZE_DEFAULT, Importance.MEDIUM, BATCH_SIZE_DOC)
        .define(BATCH_TIMEOUT_MS_CONFIG, Type.INT, BATCH_TIMEOUT_MS_DEFAULT, Importance.MEDIUM, BATCH_TIMEOUT_MS_DOC)
        .define(DEDUPLICATION_ENABLED_CONFIG, Type.BOOLEAN, DEDUPLICATION_ENABLED_DEFAULT, Importance.MEDIUM, DEDUPLICATION_ENABLED_DOC)
        .define(ETAG_HEADER_CONFIG, Type.STRING, ETAG_HEADER_DEFAULT, Importance.LOW, ETAG_HEADER_DOC)
        .define(LAST_MODIFIED_HEADER_CONFIG, Type.STRING, LAST_MODIFIED_HEADER_DEFAULT, Importance.LOW, LAST_MODIFIED_HEADER_DOC)
        .define(SSE_RECONNECT_ENABLED_CONFIG, Type.BOOLEAN, SSE_RECONNECT_ENABLED_DEFAULT, Importance.MEDIUM, SSE_RECONNECT_ENABLED_DOC)
        .define(SSE_RECONNECT_BACKOFF_MS_CONFIG, Type.INT, SSE_RECONNECT_BACKOFF_MS_DEFAULT, Importance.MEDIUM, SSE_RECONNECT_BACKOFF_MS_DOC)
        .define(SSE_MAX_RECONNECT_ATTEMPTS_CONFIG, Type.INT, SSE_MAX_RECONNECT_ATTEMPTS_DEFAULT, Importance.MEDIUM, SSE_MAX_RECONNECT_ATTEMPTS_DOC)
        .define(SOURCE_CONTENT_TYPE_CONFIG, Type.STRING, CONTENT_TYPE_DEFAULT, Importance.MEDIUM, CONTENT_TYPE_DOC);
    
    public HttpSourceConfig(Map<?, ?> originals) {
        super(originals);
    }
    
    public String getSourceType() {
        return getString(SOURCE_TYPE_CONFIG);
    }
    
    public int getPollIntervalMs() {
        return getInt(POLL_INTERVAL_MS_CONFIG);
    }
    

    
    public int getBatchSize() {
        return getInt(BATCH_SIZE_CONFIG);
    }
    
    public int getBatchTimeoutMs() {
        return getInt(BATCH_TIMEOUT_MS_CONFIG);
    }
    
    public boolean isDeduplicationEnabled() {
        return getBoolean(DEDUPLICATION_ENABLED_CONFIG);
    }
    
    public String getEtagHeader() {
        return getString(ETAG_HEADER_CONFIG);
    }
    
    public String getLastModifiedHeader() {
        return getString(LAST_MODIFIED_HEADER_CONFIG);
    }
    
    public boolean isSseReconnectEnabled() {
        return getBoolean(SSE_RECONNECT_ENABLED_CONFIG);
    }
    
    public int getSseReconnectBackoffMs() {
        return getInt(SSE_RECONNECT_BACKOFF_MS_CONFIG);
    }
    
    public int getSseMaxReconnectAttempts() {
        return getInt(SSE_MAX_RECONNECT_ATTEMPTS_CONFIG);
    }
    
    public String getContentType() {
        return getString(SOURCE_CONTENT_TYPE_CONFIG);
    }
}
