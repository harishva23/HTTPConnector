package com.example.kafka.connect.http.common;

import com.example.kafka.connect.http.config.HttpConnectorConfig;
import org.apache.hc.client5.http.classic.HttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.SSLConnectionSocketFactory;
import org.apache.hc.client5.http.ssl.DefaultHostnameVerifier;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.KeyManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.KeyManagementException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

/**
 * Manages HTTP connections with pooling and SSL support
 */
public class HttpConnectionManager {
    
    private static final Logger log = LoggerFactory.getLogger(HttpConnectionManager.class);
    
    private final HttpConnectorConfig config;
    private HttpClient httpClient;
    private PoolingHttpClientConnectionManager connectionManager;
    
    public HttpConnectionManager(HttpConnectorConfig config) {
        this.config = config;
        initializeHttpClient();
    }
    
    private void initializeHttpClient() {
        try {
            // Create connection manager with pooling
            connectionManager = new PoolingHttpClientConnectionManager();
            connectionManager.setMaxTotal(config.getMaxConnections());
            connectionManager.setDefaultMaxPerRoute(config.getMaxConnections());
            
            // Build HTTP client
            HttpClientBuilder builder = HttpClientBuilder.create()
                .setConnectionManager(connectionManager)
                .setDefaultRequestConfig(createRequestConfig());
            
        // Configure SSL if enabled
        if (config.isSslEnabled()) {
            log.info("SSL is enabled, configuring SSL context");
            try {
                configureSSL(builder);
                log.info("SSL configuration completed successfully");
            } catch (Exception e) {
                log.error("SSL configuration failed - this will cause HTTPS connections to fail", e);
                // Don't continue silently - SSL is required for HTTPS
                throw new RuntimeException("SSL configuration failed but SSL is enabled", e);
            }
        } else {
            log.info("SSL is disabled, using plain HTTP connections");
        }
            
            this.httpClient = builder.build();
            log.info("HTTP client initialized with {} max connections", config.getMaxConnections());
            
        } catch (Exception e) {
            log.error("Failed to initialize HTTP client", e);
            throw new RuntimeException("Failed to initialize HTTP client", e);
        }
    }
    
    private RequestConfig createRequestConfig() {
        return RequestConfig.custom()
            .setConnectTimeout(Timeout.ofMilliseconds(config.getConnectionTimeout()))
            .setResponseTimeout(Timeout.ofMilliseconds(config.getReadTimeout()))
            .build();
    }
    
    private void configureSSL(HttpClientBuilder builder) throws Exception {
        log.info("Configuring SSL/TLS for HTTP client");
        SSLContext sslContext = createSSLContext();
        
        // Create SSL connection socket factory with proper trust manager
        SSLConnectionSocketFactory sslSocketFactory = new SSLConnectionSocketFactory(
            sslContext,
            new String[]{"TLSv1.2", "TLSv1.3"},
            null,
            config.isHostnameVerificationEnabled() ? 
                new DefaultHostnameVerifier() : 
                new NoopHostnameVerifier()
        );
        
        // Create connection manager with SSL socket factory using the builder
        PoolingHttpClientConnectionManager connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
            .setMaxConnTotal(100)
            .setMaxConnPerRoute(20)
            .setSSLSocketFactory(sslSocketFactory)
            .build();
        
        // Set the connection manager for the HTTP client
        builder.setConnectionManager(connectionManager);
        
        log.info("SSL socket factory configured with hostname verification: {}", 
                config.isHostnameVerificationEnabled());
    }
    
    private SSLContext createSSLContext() throws Exception {
        log.info("Starting SSL context creation");
        
        SSLContext sslContext = SSLContext.getInstance("TLS");
        String tlsMode = config.getTlsMode();
        
        log.info("Creating SSL context with TLS mode: {}", tlsMode);

        // Build TrustManager from PEM CA cert if provided
        TrustManagerFactory tmf = null;
        String caPem = config.getCaCertificatePem();
        if (caPem != null && !caPem.isBlank()) {
            log.info("Loading CA certificate from PEM content (length: {} chars)", caPem.length());
            try {
                tmf = createTrustManagerFactoryFromPem(caPem);
                log.info("CA certificate loaded successfully");
            } catch (Exception e) {
                log.error("Failed to load CA certificate from PEM content", e);
                throw new RuntimeException("CA certificate loading failed", e);
            }
        } else {
            log.warn("No CA certificate provided - using default trust store");
        }

        // Build KeyManager from client cert/key ONLY if two-way TLS
        KeyManagerFactory kmf = null;
        boolean twoWay = "two-way".equalsIgnoreCase(tlsMode);
        
        if (twoWay) {
            log.info("Two-way TLS mode: Loading client certificates");
            String certPem = config.getClientCertificatePem();
            String keyPem = config.getClientPrivateKeyPem();
            if (certPem != null && !certPem.isBlank() && keyPem != null && !keyPem.isBlank()) {
                log.info("Loading client certificate and private key from PEM content");
                try {
                    kmf = createKeyManagerFactoryFromPem(certPem, keyPem);
                    log.info("Client certificate loaded successfully");
                } catch (Exception e) {
                    log.error("Failed to load client certificate from PEM content", e);
                    throw new RuntimeException("Client certificate loading failed", e);
                }
            } else {
                log.warn("Two-way TLS selected but client cert/key not provided; falling back to one-way");
            }
        } else {
            log.info("One-way TLS mode: Ignoring client certificates (if any provided)");
            // Explicitly ignore client certificates for one-way SSL
            String certPem = config.getClientCertificatePem();
            String keyPem = config.getClientPrivateKeyPem();
            if (certPem != null && !certPem.isBlank() || keyPem != null && !keyPem.isBlank()) {
                log.info("Client certificates provided but ignored due to one-way TLS mode");
            }
        }

        try {
            sslContext.init(kmf != null ? kmf.getKeyManagers() : null,
                            tmf != null ? tmf.getTrustManagers() : null,
                            null);
            
            log.info("SSL context initialized successfully with {} key managers and {} trust managers", 
                    kmf != null ? kmf.getKeyManagers().length : 0,
                    tmf != null ? tmf.getTrustManagers().length : 0);
        } catch (Exception e) {
            log.error("Failed to initialize SSL context", e);
            throw new RuntimeException("SSL context initialization failed", e);
        }
        
        return sslContext;
    }

    private TrustManagerFactory createTrustManagerFactoryFromPem(String caCertificatePem)
            throws KeyStoreException, CertificateException, NoSuchAlgorithmException, IOException {
        try {
            log.info("Parsing CA certificate from PEM content");
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            String normalizedPem = normalizePem(caCertificatePem);
            log.info("Normalized PEM content length: {} characters", normalizedPem.length());
            
            // Log first few lines of PEM for debugging
            String[] lines = normalizedPem.split("\n");
            log.debug("PEM starts with: {}", lines.length > 0 ? lines[0] : "empty");
            
            X509Certificate caCert = (X509Certificate) cf.generateCertificate(
                new ByteArrayInputStream(normalizedPem.getBytes(StandardCharsets.UTF_8))
            );
            
            log.info("CA certificate parsed successfully - Subject: {}, Issuer: {}", 
                    caCert.getSubjectDN(), caCert.getIssuerDN());

            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            trustStore.setCertificateEntry("ca", caCert);

            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
            
            log.info("TrustManagerFactory created successfully with {} trust managers", 
                    tmf.getTrustManagers().length);
            
            // Log trust manager details for debugging
            for (int i = 0; i < tmf.getTrustManagers().length; i++) {
                log.info("TrustManager[{}]: {}", i, tmf.getTrustManagers()[i].getClass().getSimpleName());
            }
            
            return tmf;
        } catch (Exception e) {
            log.error("Failed to create TrustManagerFactory from PEM content", e);
            log.error("PEM content preview: {}", caCertificatePem.substring(0, Math.min(200, caCertificatePem.length())));
            throw e;
        }
    }

    private KeyManagerFactory createKeyManagerFactoryFromPem(String certificatePem, String privateKeyPem)
            throws Exception {
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        X509Certificate clientCert = (X509Certificate) cf.generateCertificate(
            new ByteArrayInputStream(normalizePem(certificatePem).getBytes(StandardCharsets.UTF_8))
        );

        PrivateKey privateKey = parsePrivateKeyFromPem(privateKeyPem);

        KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        keyStore.load(null, null);
        keyStore.setCertificateEntry("cert", clientCert);
        keyStore.setKeyEntry("key", privateKey, new char[]{}, new java.security.cert.Certificate[]{clientCert});

        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, new char[]{});
        return kmf;
    }

    private PrivateKey parsePrivateKeyFromPem(String pem) throws NoSuchAlgorithmException, InvalidKeySpecException {
        String normalized = normalizePem(pem)
            .replace("-----BEGIN PRIVATE KEY-----", "")
            .replace("-----END PRIVATE KEY-----", "")
            .replace("-----BEGIN RSA PRIVATE KEY-----", "")
            .replace("-----END RSA PRIVATE KEY-----", "")
            .replaceAll("\\s", "");
        byte[] decoded = Base64.getDecoder().decode(normalized);
        // Prefer PKCS8; many RSA keys are PKCS8 in modern setups
        try {
            PKCS8EncodedKeySpec keySpec = new PKCS8EncodedKeySpec(decoded);
            KeyFactory kf = KeyFactory.getInstance("RSA");
            return kf.generatePrivate(keySpec);
        } catch (Exception e) {
            // Try EC if RSA fails
            PKCS8EncodedKeySpec keySpec = new PKCS8EncodedKeySpec(decoded);
            KeyFactory kf = KeyFactory.getInstance("EC");
            return kf.generatePrivate(keySpec);
        }
    }

    private String normalizePem(String pem) {
        if (pem == null || pem.isBlank()) {
            return pem;
        }
        
        // Remove any leading/trailing whitespace
        String trimmed = pem.trim();
        
        // If it doesn't contain PEM headers, return as-is
        if (!trimmed.contains("-----BEGIN")) {
            return trimmed;
        }
        
        // Ensure proper line breaks for CertificateFactory
        // Replace any Windows-style line endings with Unix-style
        String normalized = trimmed.replace("\r\n", "\n");
        
        // Ensure the PEM content has proper line breaks
        // CertificateFactory expects each line to be 64 characters or less
        StringBuilder result = new StringBuilder();
        String[] lines = normalized.split("\n");
        
        for (String line : lines) {
            String trimmedLine = line.trim();
            if (trimmedLine.isEmpty()) {
                continue; // Skip empty lines
            }
            
            if (trimmedLine.startsWith("-----")) {
                // PEM header/footer lines
                result.append(trimmedLine).append("\n");
            } else {
                // Base64 content lines - ensure they don't exceed 64 characters
                if (trimmedLine.length() > 64) {
                    // Split long lines into 64-character chunks
                    for (int i = 0; i < trimmedLine.length(); i += 64) {
                        int end = Math.min(i + 64, trimmedLine.length());
                        result.append(trimmedLine.substring(i, end)).append("\n");
                    }
                } else {
                    result.append(trimmedLine).append("\n");
                }
            }
        }
        
        return result.toString();
    }
    
    public CloseableHttpClient getHttpClient() {
        return (CloseableHttpClient) httpClient;
    }
    
    public void close() {
        if (connectionManager != null) {
            try {
                connectionManager.close();
                log.info("HTTP connection manager closed");
            } catch (Exception e) {
                log.error("Error closing connection manager", e);
            }
        }
    }
    
    public int getActiveConnections() {
        return connectionManager != null ? connectionManager.getTotalStats().getAvailable() : 0;
    }
    
    public int getMaxConnections() {
        return connectionManager != null ? connectionManager.getMaxTotal() : 0;
    }
}
