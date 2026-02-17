package com.example.kafka.connect.http.sink.config;

import com.example.kafka.connect.http.config.HttpConnectorConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Importance;

import java.util.Map;

/**
 * Configuration class for HTTP Sink Connector
 */
public class HttpSinkConfig extends HttpConnectorConfig {
    
    // Sink-specific Configuration Keys
    public static final String HTTP_METHOD_CONFIG = "http.method";
    public static final String HTTP_METHOD_DOC = "HTTP method: GET, POST, PUT, DELETE, PATCH";
    
    public static final String SINK_CONTENT_TYPE_CONFIG = "http.sink.content.type";
    public static final String CONTENT_TYPE_DOC = "Content type: json, xml, form-data, binary";
    
    public static final String SINK_BATCH_SIZE_CONFIG = "http.sink.batch.size";
    public static final String BATCH_SIZE_DOC = "Batch size for processing records";
    
    public static final String SINK_BATCH_TIMEOUT_MS_CONFIG = "http.sink.batch.timeout.ms";
    public static final String BATCH_TIMEOUT_MS_DOC = "Batch timeout in milliseconds";
    
    public static final String REQUEST_BODY_TEMPLATE_CONFIG = "http.request.body.template";
    public static final String REQUEST_BODY_TEMPLATE_DOC = "Template for request body (supports ${record} placeholder)";
    
    public static final String SUCCESS_STATUS_CODES_CONFIG = "http.success.status.codes";
    public static final String SUCCESS_STATUS_CODES_DOC = "Comma-separated list of success status codes (default: 200,201,202,204)";
    
    public static final String RESPONSE_HANDLING_CONFIG = "http.response.handling";
    public static final String RESPONSE_HANDLING_DOC = "Response handling: ignore, log, validate";
    
    public static final String FORM_DATA_FIELD_CONFIG = "http.form.data.field";
    public static final String FORM_DATA_FIELD_DOC = "Field name for form-data (default: data)";
    
    public static final String BINARY_ENCODING_CONFIG = "http.binary.encoding";
    public static final String BINARY_ENCODING_DOC = "Binary encoding: base64, hex, raw";
    
    // Default Values
    public static final String HTTP_METHOD_DEFAULT = "POST";
    public static final String CONTENT_TYPE_DEFAULT = "json";
    public static final int BATCH_SIZE_DEFAULT = 100;
    public static final int BATCH_TIMEOUT_MS_DEFAULT = 5000;
    public static final String SUCCESS_STATUS_CODES_DEFAULT = "200,201,202,204";
    public static final String RESPONSE_HANDLING_DEFAULT = "validate";
    public static final String FORM_DATA_FIELD_DEFAULT = "data";
    public static final String BINARY_ENCODING_DEFAULT = "base64";
    
    public static final ConfigDef CONFIG_DEF = HttpConnectorConfig.CONFIG_DEF
        .define(HTTP_METHOD_CONFIG, Type.STRING, HTTP_METHOD_DEFAULT, Importance.HIGH, HTTP_METHOD_DOC)
        .define(SINK_CONTENT_TYPE_CONFIG, Type.STRING, CONTENT_TYPE_DEFAULT, Importance.HIGH, CONTENT_TYPE_DOC)
        .define(SINK_BATCH_SIZE_CONFIG, Type.INT, BATCH_SIZE_DEFAULT, Importance.MEDIUM, BATCH_SIZE_DOC)
        .define(SINK_BATCH_TIMEOUT_MS_CONFIG, Type.INT, BATCH_TIMEOUT_MS_DEFAULT, Importance.MEDIUM, BATCH_TIMEOUT_MS_DOC)
        .define(REQUEST_BODY_TEMPLATE_CONFIG, Type.STRING, null, Importance.MEDIUM, REQUEST_BODY_TEMPLATE_DOC)
        .define(SUCCESS_STATUS_CODES_CONFIG, Type.STRING, SUCCESS_STATUS_CODES_DEFAULT, Importance.MEDIUM, SUCCESS_STATUS_CODES_DOC)
        .define(RESPONSE_HANDLING_CONFIG, Type.STRING, RESPONSE_HANDLING_DEFAULT, Importance.MEDIUM, RESPONSE_HANDLING_DOC)
        .define(FORM_DATA_FIELD_CONFIG, Type.STRING, FORM_DATA_FIELD_DEFAULT, Importance.LOW, FORM_DATA_FIELD_DOC)
        .define(BINARY_ENCODING_CONFIG, Type.STRING, BINARY_ENCODING_DEFAULT, Importance.LOW, BINARY_ENCODING_DOC);
    
    public HttpSinkConfig(Map<?, ?> originals) {
        super(originals);
    }
    
    public String getHttpMethod() {
        return getString(HTTP_METHOD_CONFIG);
    }
    
    public String getContentType() {
        return getString(SINK_CONTENT_TYPE_CONFIG);
    }
    
    public int getBatchSize() {
        return getInt(SINK_BATCH_SIZE_CONFIG);
    }
    
    public int getBatchTimeoutMs() {
        return getInt(SINK_BATCH_TIMEOUT_MS_CONFIG);
    }
    
    public String getRequestBodyTemplate() {
        return getString(REQUEST_BODY_TEMPLATE_CONFIG);
    }
    
    public String getSuccessStatusCodes() {
        return getString(SUCCESS_STATUS_CODES_CONFIG);
    }
    
    public String getResponseHandling() {
        return getString(RESPONSE_HANDLING_CONFIG);
    }
    
    public String getFormDataField() {
        return getString(FORM_DATA_FIELD_CONFIG);
    }
    
    public String getBinaryEncoding() {
        return getString(BINARY_ENCODING_CONFIG);
    }
}
