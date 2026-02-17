# HTTP Kafka Connect Connector

A comprehensive Apache Kafka Connect connector for HTTP/HTTPS endpoints with enterprise-grade security, flexible authentication, and production-ready deployment capabilities.

## Features

### 🔄 Dual Mode Operation

- **Source Connector**: HTTP → Kafka (consumes HTTP data, sends to Kafka)
- **Sink Connector**: Kafka → HTTP (consumes Kafka messages, sends to HTTP endpoints)

### 🌐 HTTP/HTTPS Support

- **Protocol Support**: HTTP and HTTPS endpoints
- **SSL/TLS Configuration**: Certificate validation and trust store management
- **Connection Pooling**: Optimized performance with connection reuse

### 🔐 Authentication Methods

- **JWT Bearer Token**: Primary authentication via Authorization headers
- **Basic Authentication**: Username/password authentication
- **API Key**: Custom API key authentication
- **OAuth2**: OAuth2 authentication flow
- **Digest Authentication**: Digest authentication mechanism
- **Custom Headers**: User-configurable headers for additional authentication
- **No Authentication**: For development and testing environments

### 📡 Source Connector Types

- **Polling Source**:
  - Configurable polling intervals
  - Duplicate prevention using ETags and Last-Modified headers
  - Batch processing for efficiency
- **SSE (Server-Sent Events) Source**:
  - Real-time streaming from HTTP endpoints
  - Automatic reconnection with exponential backoff
  - Continuous data flow without polling

### 📤 Sink Connector Capabilities

- **HTTP Methods**: POST, PUT, GET, DELETE, PATCH
- **Content Types**: JSON, XML, form-data, binary
- **Custom Headers**: User-configurable headers
- **Batch Processing**: Configurable batch sizes and timing

### ⚡ Performance & Reliability

- **Rate Limiting**: Built-in throttling to prevent overwhelming endpoints
- **Error Handling**: Exponential backoff retry logic with circuit breaker
- **Batching**: Efficient batch processing for both source and sink
- **Connection Management**: Optimized connection pooling

## Installation

### Prerequisites

- Java 11 or higher
- Apache Kafka Connect 3.6.0 or higher
- Maven 3.6 or higher

### Build

```bash
cd http-kafka-connector
mvn clean package
```

### Install

Copy the generated JAR file to your Kafka Connect plugins directory:

```bash
cp target/kafka-connect-http-custom-1.0.0.jar /path/to/kafka/connect/plugins/
```

## Configuration

### Source Connector Configuration

#### Basic Configuration

```properties
name=http-source-connector
connector.class=com.example.kafka.connect.http.source.HttpSourceConnector
tasks.max=1

# HTTP Configuration
http.url=https://api.example.com/data
http.source.type=polling
kafka.topic=http-data-topic

# Authentication
http.auth.type=jwt
http.auth.jwt.token=your-jwt-token-here

# Polling Configuration
http.poll.interval.ms=5000
http.batch.size=100
http.batch.timeout.ms=5000

# Deduplication
http.deduplication.enabled=true
http.etag.header=ETag
http.last.modified.header=Last-Modified

# Rate Limiting
http.rate.limit.requests.per.second=100

# SSL/TLS (optional)
http.ssl.enabled=true
http.ssl.truststore.path=/path/to/truststore.jks
http.ssl.truststore.password=truststore-password
```

#### SSE Source Configuration

```properties
name=http-sse-source-connector
connector.class=com.example.kafka.connect.http.source.HttpSourceConnector
tasks.max=1

# HTTP Configuration
http.url=https://api.example.com/events
http.source.type=sse
kafka.topic=sse-events-topic

# Authentication
http.auth.type=jwt
http.auth.jwt.token=your-jwt-token-here

# SSE Configuration
http.sse.reconnect.enabled=true
http.sse.reconnect.backoff.ms=5000
http.sse.max.reconnect.attempts=10

# Batch Configuration
http.batch.size=50
http.batch.timeout.ms=1000

# Rate Limiting
http.rate.limit.requests.per.second=50
```

### Sink Connector Configuration

#### Basic Configuration

```properties
name=http-sink-connector
connector.class=com.example.kafka.connect.http.sink.HttpSinkConnector
tasks.max=1

# HTTP Configuration
http.url=https://api.example.com/webhook
http.method=POST
http.content.type=json

# Authentication
http.auth.type=jwt
http.auth.jwt.token=your-jwt-token-here

# Batch Configuration
http.batch.size=100
http.batch.timeout.ms=5000

# Response Handling
http.success.status.codes=200,201,202,204
http.response.handling=validate

# Rate Limiting
http.rate.limit.requests.per.second=100
```

#### Different Content Types

```properties
# JSON Content
http.content.type=json

# XML Content
http.content.type=xml

# Form Data
http.content.type=form-data
http.form.data.field=data

# Binary Content
http.content.type=binary
http.binary.encoding=base64
```

## Usage Examples

### REST API Source Connector

```bash
# Create polling source connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "rest-api-source",
    "config": {
      "connector.class": "com.example.kafka.connect.http.source.HttpSourceConnector",
      "tasks.max": "1",
      "http.url": "https://jsonplaceholder.typicode.com/posts",
      "http.source.type": "polling",
      "kafka.topic": "posts-topic",
      "http.auth.type": "none",
      "http.poll.interval.ms": "10000",
      "http.batch.size": "10",
      "http.deduplication.enabled": "true"
    }
  }'
```

### Webhook Sink Connector

```bash
# Create webhook sink connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "webhook-sink",
    "config": {
      "connector.class": "com.example.kafka.connect.http.sink.HttpSinkConnector",
      "tasks.max": "1",
      "http.url": "https://webhook.site/your-unique-url",
      "http.method": "POST",
      "http.content.type": "json",
      "http.auth.type": "none",
      "http.batch.size": "50",
      "http.batch.timeout.ms": "5000",
      "topics": "source-topic"
    }
  }'
```

### SSE Event Stream Source

```bash
# Create SSE source connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "sse-source",
    "config": {
      "connector.class": "com.example.kafka.connect.http.source.HttpSourceConnector",
      "tasks.max": "1",
      "http.url": "https://api.example.com/events",
      "http.source.type": "sse",
      "kafka.topic": "events-topic",
      "http.auth.type": "jwt",
      "http.auth.jwt.token": "your-jwt-token",
      "http.sse.reconnect.enabled": "true",
      "http.sse.max.reconnect.attempts": "10"
    }
  }'
```

## Authentication Examples

### JWT Bearer Token

```properties
http.auth.type=jwt
http.auth.jwt.token=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...
```

### Basic Authentication

```properties
http.auth.type=basic
http.auth.username=your-username
http.auth.password=your-password
```

### API Key

```properties
http.auth.type=api_key
http.auth.api.key=your-api-key
http.auth.api.key.header=X-API-Key
```

### Custom Headers

```properties
http.headers=User-Agent:MyApp/1.0,X-Custom-Header:custom-value
```

## SSL/TLS Configuration

### Basic SSL

```properties
http.ssl.enabled=true
```

### Custom Truststore

```properties
http.ssl.enabled=true
http.ssl.truststore.path=/path/to/truststore.jks
http.ssl.truststore.password=truststore-password
```

### Client Certificate

```properties
http.ssl.enabled=true
http.ssl.keystore.path=/path/to/keystore.jks
http.ssl.keystore.password=keystore-password
```

## Monitoring

### Connector Status

```bash
# Check connector status
curl -X GET http://localhost:8083/connectors/http-source-connector/status

# Check task status
curl -X GET http://localhost:8083/connectors/http-source-connector/tasks/0/status
```

### Logs

```bash
# View connector logs
tail -f logs/http-connector.log
```

## Troubleshooting

### Common Issues

1. **Connection Timeout**

   - Increase `http.connection.timeout.ms`
   - Check network connectivity
   - Verify SSL configuration

2. **Rate Limiting**

   - Adjust `http.rate.limit.requests.per.second`
   - Check endpoint rate limits

3. **Authentication Errors**

   - Verify JWT token validity
   - Check username/password
   - Ensure API key is correct

4. **SSL Certificate Issues**
   - Verify truststore configuration
   - Check certificate validity
   - Ensure proper SSL configuration

### Debug Mode

```properties
# Enable debug logging
logging.level.com.example.kafka.connect.http=DEBUG
```

## Development

### Building from Source

```bash
git clone <repository-url>
cd http-kafka-connector
mvn clean package
```

### Running Tests

```bash
mvn test
```

### Code Style

The project follows standard Java coding conventions and uses Maven for build management.

## License

This project is licensed under the Apache License 2.0.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## Support

For issues and questions:

- Check the troubleshooting section
- Review the logs
- Open an issue on GitHub
- Contact the development team
