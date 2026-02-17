package com.example.kafka.connect.http.common;

import com.example.kafka.connect.http.config.HttpConnectorConfig;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.message.BasicHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Manages authentication for HTTP requests
 */
public class AuthenticationManager {
    
    private static final Logger log = LoggerFactory.getLogger(AuthenticationManager.class);
    
    private final HttpConnectorConfig config;
    private final Map<String, String> customHeaders;
    
    public AuthenticationManager(HttpConnectorConfig config) {
        this.config = config;
        this.customHeaders = parseCustomHeaders();
    }
    
    /**
     * Get authentication headers based on configuration
     */
    public List<Header> getAuthenticationHeaders() {
        List<Header> headers = new ArrayList<>();
        
        String authType = config.getAuthType().toLowerCase();
        
        switch (authType) {
            case "jwt":
                addJwtHeaders(headers);
                break;
            case "basic":
                addBasicAuthHeaders(headers);
                break;
            case "api_key":
                addApiKeyHeaders(headers);
                break;
            case "oauth2":
                addOAuth2Headers(headers);
                break;
            case "digest":
                addDigestHeaders(headers);
                break;
            case "none":
                log.debug("No authentication configured");
                break;
            default:
                log.warn("Unknown authentication type: {}", authType);
        }
        
        // Add custom headers
        addCustomHeaders(headers);
        
        return headers;
    }
    
    private void addJwtHeaders(List<Header> headers) {
        String jwtToken = config.getJwtToken();
        if (jwtToken != null && !jwtToken.trim().isEmpty()) {
            headers.add(new BasicHeader("Authorization", "Bearer " + jwtToken));
            log.debug("Added JWT Bearer token authentication");
        } else {
            log.warn("JWT authentication configured but no token provided");
        }
    }
    
    private void addBasicAuthHeaders(List<Header> headers) {
        String username = config.getUsername();
        String password = config.getPassword();
        
        if (username != null && password != null) {
            String credentials = username + ":" + password;
            String encodedCredentials = java.util.Base64.getEncoder().encodeToString(credentials.getBytes());
            headers.add(new BasicHeader("Authorization", "Basic " + encodedCredentials));
            log.debug("Added Basic authentication");
        } else {
            log.warn("Basic authentication configured but username or password missing");
        }
    }
    
    private void addApiKeyHeaders(List<Header> headers) {
        String apiKey = config.getApiKey();
        String apiKeyHeader = config.getApiKeyHeader();
        
        if (apiKey != null && !apiKey.trim().isEmpty()) {
            headers.add(new BasicHeader(apiKeyHeader, apiKey));
            log.debug("Added API key authentication with header: {}", apiKeyHeader);
        } else {
            log.warn("API key authentication configured but no key provided");
        }
    }
    
    private void addOAuth2Headers(List<Header> headers) {
        // For OAuth2, we'll use the JWT token as the OAuth2 access token
        // In a full implementation, this would handle the OAuth2 flow
        String jwtToken = config.getJwtToken();
        if (jwtToken != null && !jwtToken.trim().isEmpty()) {
            headers.add(new BasicHeader("Authorization", "Bearer " + jwtToken));
            log.debug("Added OAuth2 Bearer token authentication");
        } else {
            log.warn("OAuth2 authentication configured but no token provided");
        }
    }
    
    private void addDigestHeaders(List<Header> headers) {
        // Digest authentication requires a challenge-response mechanism
        // For now, we'll log that it's not fully implemented
        log.warn("Digest authentication is not fully implemented yet");
    }
    
    private void addCustomHeaders(List<Header> headers) {
        for (Map.Entry<String, String> entry : customHeaders.entrySet()) {
            headers.add(new BasicHeader(entry.getKey(), entry.getValue()));
            log.debug("Added custom header: {} = {}", entry.getKey(), "***");
        }
    }
    
    private Map<String, String> parseCustomHeaders() {
        Map<String, String> headers = new HashMap<>();
        String customHeadersStr = config.getCustomHeaders();
        
        if (customHeadersStr != null && !customHeadersStr.trim().isEmpty()) {
            String[] pairs = customHeadersStr.split(",");
            for (String pair : pairs) {
                String[] keyValue = pair.trim().split(":");
                if (keyValue.length == 2) {
                    headers.put(keyValue[0].trim(), keyValue[1].trim());
                } else {
                    log.warn("Invalid custom header format: {}", pair);
                }
            }
        }
        
        return headers;
    }
    
    /**
     * Validate authentication configuration
     */
    public boolean validateConfiguration() {
        String authType = config.getAuthType().toLowerCase();
        
        switch (authType) {
            case "jwt":
                return config.getJwtToken() != null && !config.getJwtToken().trim().isEmpty();
            case "basic":
                return config.getUsername() != null && config.getPassword() != null;
            case "api_key":
                return config.getApiKey() != null && !config.getApiKey().trim().isEmpty();
            case "oauth2":
                return config.getJwtToken() != null && !config.getJwtToken().trim().isEmpty();
            case "digest":
                log.warn("Digest authentication validation not implemented");
                return false;
            case "none":
                return true;
            default:
                log.error("Unknown authentication type: {}", authType);
                return false;
        }
    }
    
    public Map<String, String> getCustomHeaders() {
        return new HashMap<>(customHeaders);
    }
}
