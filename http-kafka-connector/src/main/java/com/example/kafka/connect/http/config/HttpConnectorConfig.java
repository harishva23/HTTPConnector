package com.example.kafka.connect.http.config;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Importance;

import java.util.Map;

/**
 * Base configuration class for HTTP Connector with common settings
 */
public class HttpConnectorConfig extends AbstractConfig {
    
    // Common Configuration Keys
    public static final String URL_CONFIG = "http.url";
    public static final String URL_DOC = "The HTTP endpoint URL";
    
    public static final String AUTH_TYPE_CONFIG = "http.auth.type";
    public static final String AUTH_TYPE_DOC = "Authentication type: none, basic, jwt, api_key, oauth2, digest";
    
    public static final String JWT_TOKEN_CONFIG = "http.auth.jwt.token";
    public static final String JWT_TOKEN_DOC = "JWT Bearer token for authentication";
    
    public static final String USERNAME_CONFIG = "http.auth.username";
    public static final String USERNAME_DOC = "Username for basic authentication";
    
    public static final String PASSWORD_CONFIG = "http.auth.password";
    public static final String PASSWORD_DOC = "Password for basic authentication";
    
    public static final String API_KEY_CONFIG = "http.auth.api.key";
    public static final String API_KEY_DOC = "API key for authentication";
    
    public static final String API_KEY_HEADER_CONFIG = "http.auth.api.key.header";
    public static final String API_KEY_HEADER_DOC = "Header name for API key (default: X-API-Key)";
    
    public static final String CUSTOM_HEADERS_CONFIG = "http.headers";
    public static final String CUSTOM_HEADERS_DOC = "Custom headers in format key1:value1,key2:value2";
    
    public static final String SSL_ENABLED_CONFIG = "http.ssl.enabled";
    public static final String SSL_ENABLED_DOC = "Enable SSL/TLS for HTTPS connections";
    
    // Removed JKS-specific properties in favor of PEM-based configuration
    
    public static final String CONNECTION_TIMEOUT_CONFIG = "http.connection.timeout.ms";
    public static final String CONNECTION_TIMEOUT_DOC = "Connection timeout in milliseconds";
    
    public static final String READ_TIMEOUT_CONFIG = "http.read.timeout.ms";
    public static final String READ_TIMEOUT_DOC = "Read timeout in milliseconds";
    
    public static final String MAX_CONNECTIONS_CONFIG = "http.max.connections";
    public static final String MAX_CONNECTIONS_DOC = "Maximum number of connections in pool";
    
    public static final String RATE_LIMIT_CONFIG = "http.rate.limit.requests.per.second";
    public static final String RATE_LIMIT_DOC = "Rate limit in requests per second";
    
    public static final String RETRY_MAX_ATTEMPTS_CONFIG = "http.retry.max.attempts";
    public static final String RETRY_MAX_ATTEMPTS_DOC = "Maximum number of retry attempts";
    
    public static final String RETRY_BACKOFF_MS_CONFIG = "http.retry.backoff.ms";
    public static final String RETRY_BACKOFF_MS_DOC = "Backoff time between retries in milliseconds";
    
    public static final String TOPICS_CONFIG = "topics";
    public static final String TOPICS_DOC = "Kafka topics (comma-separated list)";
    
    // SSL/TLS PEM-based configuration (optional, preferred)
    public static final String SSL_TLS_MODE_CONFIG = "http.ssl.tls.mode";
    public static final String SSL_TLS_MODE_DOC = "TLS mode: one-way (server auth) or two-way (mutual auth)";
    public static final String SSL_TLS_MODE_DEFAULT = "one-way";
    
    public static final String SSL_CA_CERT_PEM_CONFIG = "http.ssl.ca.certificate.content";
    public static final String SSL_CA_CERT_PEM_DOC = "PEM-encoded CA certificate content used to validate server certificates";
    
    public static final String SSL_CLIENT_CERT_PEM_CONFIG = "http.ssl.certificate.content";
    public static final String SSL_CLIENT_CERT_PEM_DOC = "PEM-encoded client certificate content for two-way TLS";
    
    public static final String SSL_CLIENT_KEY_PEM_CONFIG = "http.ssl.private.key.content";
    public static final String SSL_CLIENT_KEY_PEM_DOC = "PEM-encoded client private key content for two-way TLS (PKCS#8 preferred)";
    
    public static final String SSL_HOSTNAME_VERIFIER_CONFIG = "http.ssl.hostname.verifier";
    public static final String SSL_HOSTNAME_VERIFIER_DOC = "Whether to verify the server hostname in SSL certificate";
    public static final boolean SSL_HOSTNAME_VERIFIER_DEFAULT = true;
    
    // Default Values
    public static final String AUTH_TYPE_DEFAULT = "none";
    public static final String API_KEY_HEADER_DEFAULT = "X-API-Key";
    public static final boolean SSL_ENABLED_DEFAULT = false;
    public static final int CONNECTION_TIMEOUT_DEFAULT = 30000;
    public static final int READ_TIMEOUT_DEFAULT = 60000;
    public static final int MAX_CONNECTIONS_DEFAULT = 20;
    public static final int RATE_LIMIT_DEFAULT = 100;
    public static final int RETRY_MAX_ATTEMPTS_DEFAULT = 3;
    public static final int RETRY_BACKOFF_MS_DEFAULT = 1000;
    
    public static final ConfigDef CONFIG_DEF = new ConfigDef()
        .define(URL_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH, URL_DOC)
        .define(AUTH_TYPE_CONFIG, Type.STRING, AUTH_TYPE_DEFAULT, Importance.MEDIUM, AUTH_TYPE_DOC)
        .define(JWT_TOKEN_CONFIG, Type.STRING, null, Importance.MEDIUM, JWT_TOKEN_DOC)
        .define(USERNAME_CONFIG, Type.STRING, null, Importance.MEDIUM, USERNAME_DOC)
        .define(PASSWORD_CONFIG, Type.PASSWORD, null, Importance.MEDIUM, PASSWORD_DOC)
        .define(API_KEY_CONFIG, Type.STRING, null, Importance.MEDIUM, API_KEY_DOC)
        .define(API_KEY_HEADER_CONFIG, Type.STRING, API_KEY_HEADER_DEFAULT, Importance.LOW, API_KEY_HEADER_DOC)
        .define(CUSTOM_HEADERS_CONFIG, Type.STRING, null, Importance.LOW, CUSTOM_HEADERS_DOC)
        .define(SSL_ENABLED_CONFIG, Type.BOOLEAN, SSL_ENABLED_DEFAULT, Importance.MEDIUM, SSL_ENABLED_DOC)
        
        .define(CONNECTION_TIMEOUT_CONFIG, Type.INT, CONNECTION_TIMEOUT_DEFAULT, Importance.MEDIUM, CONNECTION_TIMEOUT_DOC)
        .define(READ_TIMEOUT_CONFIG, Type.INT, READ_TIMEOUT_DEFAULT, Importance.MEDIUM, READ_TIMEOUT_DOC)
        .define(MAX_CONNECTIONS_CONFIG, Type.INT, MAX_CONNECTIONS_DEFAULT, Importance.MEDIUM, MAX_CONNECTIONS_DOC)
        .define(RATE_LIMIT_CONFIG, Type.INT, RATE_LIMIT_DEFAULT, Importance.MEDIUM, RATE_LIMIT_DOC)
        .define(RETRY_MAX_ATTEMPTS_CONFIG, Type.INT, RETRY_MAX_ATTEMPTS_DEFAULT, Importance.MEDIUM, RETRY_MAX_ATTEMPTS_DOC)
        .define(RETRY_BACKOFF_MS_CONFIG, Type.INT, RETRY_BACKOFF_MS_DEFAULT, Importance.MEDIUM, RETRY_BACKOFF_MS_DOC)
        .define(TOPICS_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH, TOPICS_DOC);
        
    // Extend with SSL/TLS PEM options (do not break existing JKS options)
    static {
        CONFIG_DEF
            .define(SSL_TLS_MODE_CONFIG, Type.STRING, SSL_TLS_MODE_DEFAULT, Importance.MEDIUM, SSL_TLS_MODE_DOC)
            .define(SSL_CA_CERT_PEM_CONFIG, Type.STRING, null, Importance.MEDIUM, SSL_CA_CERT_PEM_DOC)
            .define(SSL_CLIENT_CERT_PEM_CONFIG, Type.STRING, null, Importance.MEDIUM, SSL_CLIENT_CERT_PEM_DOC)
            .define(SSL_CLIENT_KEY_PEM_CONFIG, Type.STRING, null, Importance.MEDIUM, SSL_CLIENT_KEY_PEM_DOC)
            .define(SSL_HOSTNAME_VERIFIER_CONFIG, Type.BOOLEAN, SSL_HOSTNAME_VERIFIER_DEFAULT, Importance.MEDIUM, SSL_HOSTNAME_VERIFIER_DOC);
    }
    
    public HttpConnectorConfig(Map<?, ?> originals) {
        super(CONFIG_DEF, originals);
    }
    
    public String getUrl() {
        return getString(URL_CONFIG);
    }
    
    public String getAuthType() {
        return getString(AUTH_TYPE_CONFIG);
    }
    
    public String getJwtToken() {
        return getString(JWT_TOKEN_CONFIG);
    }
    
    public String getUsername() {
        return getString(USERNAME_CONFIG);
    }
    
    public String getPassword() {
        return getPassword(PASSWORD_CONFIG).value();
    }
    
    public String getApiKey() {
        return getString(API_KEY_CONFIG);
    }
    
    public String getApiKeyHeader() {
        return getString(API_KEY_HEADER_CONFIG);
    }
    
    public String getCustomHeaders() {
        return getString(CUSTOM_HEADERS_CONFIG);
    }
    
    public boolean isSslEnabled() {
        return getBoolean(SSL_ENABLED_CONFIG);
    }
    
    // JKS getters removed
    
    public int getConnectionTimeout() {
        return getInt(CONNECTION_TIMEOUT_CONFIG);
    }
    
    public int getReadTimeout() {
        return getInt(READ_TIMEOUT_CONFIG);
    }
    
    public int getMaxConnections() {
        return getInt(MAX_CONNECTIONS_CONFIG);
    }
    
    public int getRateLimit() {
        return getInt(RATE_LIMIT_CONFIG);
    }
    
    public int getRetryMaxAttempts() {
        return getInt(RETRY_MAX_ATTEMPTS_CONFIG);
    }
    
    public int getRetryBackoffMs() {
        return getInt(RETRY_BACKOFF_MS_CONFIG);
    }
    
    public String getTopics() {
        return getString(TOPICS_CONFIG);
    }
    
    // SSL/TLS getters
    public String getTlsMode() { return getString(SSL_TLS_MODE_CONFIG); }
    public String getCaCertificatePem() { return getString(SSL_CA_CERT_PEM_CONFIG); }
    public String getClientCertificatePem() { return getString(SSL_CLIENT_CERT_PEM_CONFIG); }
    public String getClientPrivateKeyPem() { return getString(SSL_CLIENT_KEY_PEM_CONFIG); }
    public boolean isHostnameVerificationEnabled() { return getBoolean(SSL_HOSTNAME_VERIFIER_CONFIG); }
}
