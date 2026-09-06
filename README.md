# NotificationService 🚀

A real-time notification microservice built with **Spring Boot 3**, **Apache Kafka**, **Redis**, and **WebSockets (STOMP)**. It ingests discount notifications from Kafka, ensures **strictly-once consumer idempotency** via Redis deduplication, and broadcasts alerts to active web clients in real time.

---

## 1. Architecture Overview

```mermaid
flowchart LR
    subgraph KafkaCluster["Apache Kafka Broker"]
        TOPIC["discountNotifTopic"]
        DLT["discountNotifTopic.DLT"]
    end

    subgraph NotificationApp["Notification Service"]
        KC[KafkaConsumerService<br/>Single-Record Consumer]
        EH["DefaultErrorHandler<br/>(1s -> 2s -> 4s Exponential BackOff)"]
        DLR["DeadLetterPublishingRecoverer"]
        DEDUP[NotificationDeduplicator<br/>Redis SETNX with TTL]
        NS[NotificationService]
        WS[SimpMessagingTemplate<br/>STOMP Broker]
    end

    subgraph Storage["Redis Store"]
        REDIS[("Redis Cache<br/>(Deduplication Keys)")]
    end

    subgraph Clients["Connected Web Clients"]
        C1["Client #50 (/topic/client/50)"]
        C2["Client #123 (/topic/client/123)"]
    end

    TOPIC -->|Poll DiscountNotification| KC
    KC -.->|On Fatal Error / Exhausted| EH
    EH -->|Publish failed record| DLR
    DLR -->|Route| DLT
    KC -->|Translate| NS
    NS -->|Check Idempotency Key| DEDUP
    DEDUP <-->|Atomic SETNX| REDIS
    DEDUP -->|Duplicate| DROP[Drop Message]
    DEDUP -->|New Event| NS
    NS -->|Push /topic/client/{clientId}| WS
    WS --> C1
    WS --> C2
```

---

## 2. Key Features & Engineering Highlights

- **🔒 Consumer Idempotency (Redis `SETNX`)**:
  - Uses an atomic Redis key (`notif:dedup:{productId}:{clientId}:{discount}`) with a configurable 60-minute TTL.
  - Guarantees that clients never receive duplicate WebSocket alerts on Kafka consumer rebalances, retries, or offset resets.
- **🛡️ Poison Pill Resilience (`ErrorHandlingDeserializer`)**:
  - Wraps key and value deserializers (`StringDeserializer` and `JsonDeserializer`) to prevent consumer poll thread freezes on malformed payloads.
- **📦 Dead Letter Topic (DLT) Recovery**:
  - Automatically routes unrecoverable or invalid messages to `discountNotifTopic.DLT` after exponential retry exhaustion (1s $\to$ 2s $\to$ 4s, 10s max backoff).
  - Immediately skips retries (0 attempts) for non-retryable exceptions (e.g. `IllegalArgumentException`).
- **⚡ Single-Record Consumption (`RECORD` Ack Mode)**:
  - Eliminates partial batch processing failures and ensures granular per-record offset commits.
- **☕ Modern Java 17 Records & Type-Safe Config**:
  - DTOs structured as immutable Java `record`s.
  - Strongly-typed `@ConfigurationProperties` (`KafkaConfigProperties`, `AppNotificationProperties`, `WebSocketProperties`).
- **📊 Observability & Distributed Tracing**:
  - Micrometer observation, latency histograms, and Zipkin distributed tracing enabled out-of-the-box.

---

## 3. WebSocket Connection Guide

### A. Connect to STOMP Endpoint
- **URL**: `ws://<host>:7099/ws` (with SockJS fallback support)

### B. Subscribe to Client Topic
- **Topic Pattern**: `/topic/client/{clientId}`
- **Example for Client ID `50`**:
  ```javascript
  const socket = new SockJS('http://localhost:7099/ws');
  const stompClient = Stomp.over(socket);

  stompClient.connect({}, function (frame) {
      console.log('Connected: ' + frame);
      
      stompClient.subscribe('/topic/client/50', function (message) {
          const notification = JSON.parse(message.body);
          console.log('Discount received:', notification);
          // notification: { productId: 100, clientId: 50, discount: 25.0 }
      });
  });
  ```

### C. Payload Structure (`DiscountNotification`)
```json
{
  "productId": 100,
  "clientId": 50,
  "discount": 25.0
}
```

---

## 4. Configuration & Environment Variables

| Environment Variable | Property Path | Default Value | Description |
| :--- | :--- | :--- | :--- |
| `SERVER_PORT` | `server.port` | `7099` | HTTP & WebSocket server port |
| `KAFKA_BOOTSTRAP_SERVERS` | `spring.kafka.bootstrap-servers` | `127.0.0.1:29092` | Kafka broker address |
| `SPRING_KAFKA_CONSUMER_GROUP_ID` | `spring.kafka.consumer.group-id` | `notification_group` | Consumer group identifier |
| `SPRING_KAFKA_CONSUMER_AUTO_OFFSET_RESET`| `spring.kafka.consumer.auto-offset-reset`| `earliest` | Offset reset strategy |
| `KAFKA_TOPIC_DISCOUNT` | `spring.kafka.topic.discount` | `discountNotifTopic` | Target topic for discount notifications |
| `REDIS_HOST` | `spring.data.redis.host` | `localhost` | Redis server hostname |
| `REDIS_PORT` | `spring.data.redis.port` | `6379` | Redis server port |
| `NOTIFICATION_DEDUP_TTL_MINUTES` | `app.notification.dedup-ttl-minutes` | `60` | Redis idempotency key TTL in minutes |
| `EUREKA_SERVER_URL` | `eureka.client.service-url.defaultZone` | `http://localhost:8761/eureka/` | Netflix Eureka discovery URL |
| `ZIPKIN_URL` | `management.zipkin.tracing.endpoint` | `http://localhost:9411/api/v2/spans` | Distributed tracing Zipkin endpoint |
| `WS_ENDPOINT` | `websocket.endpoint` | `/ws` | STOMP WebSocket connection path |
| `WS_CLIENT_TOPIC_PREFIX` | `websocket.client-topic-prefix` | `/topic/client/` | STOMP client destination prefix |

---

## 5. Build, Test & Run

### A. Run Tests (with Testcontainers Kafka & Redis)
```bash
./mvnw clean test
```

### B. Run Locally
```bash
./mvnw spring-boot:run
```

### C. Build Docker Image
```bash
docker build -t notification-service:latest .
```

---

## 6. Kubernetes Deployment

The project includes production-ready manifests in [`k8s/`](k8s/):

```bash
# Apply ConfigMap, Deployment, and Service via Kustomize
kubectl apply -k k8s/

# Verify Pod status
kubectl get pods -l app=notification-service

# Check logs
kubectl logs -l app=notification-service -f
```
