# VitalForge Notification Service — Design Document

**Service:** `vital-forge-notification-service-v1`
**Stack:** Java 21, Spring Boot 3, Kafka, PostgreSQL, Firebase FCM
**Hosting:** Railway (Spring Boot), Supabase (Postgres), Confluent Cloud (Kafka)
**Date:** 2026-04-05

---

## Goal

A standalone Spring Boot microservice that:
1. Consumes workout events from Rails via Kafka
2. Sends push notifications to the React Native mobile app via Firebase FCM
3. Exposes REST endpoints for the mobile app to register device tokens and fetch notification history

Primary purpose: refresh and demonstrate Java, Spring Boot, Kafka, and microservice skills for interviews.

---

## Section 1: Architecture

### Services and Communication

```
┌─────────────────────────────────────────────────────────────────┐
│ React Native (Expo)                                              │
│   On app load: POST /api/v1/devices/token → Spring Boot         │
│   On notification tap: open workout summary screen              │
│   Receives: FCM push notifications                              │
└────────────┬──────────────────────────────────┬─────────────────┘
             │ REST (existing)                  │ REST (new, direct)
             ▼                                  ▼
┌────────────────────┐              ┌───────────────────────────┐
│  Rails API         │              │  Spring Boot              │
│  (Railway)         │              │  Notification Service     │
│  Supabase PG       │              │  (Railway)                │
│                    │              │  Supabase Postgres        │
│  Publishes events: │              │                           │
│  - workout.logged  │──Kafka──────▶│  Consumes events          │
│  - goal.achieved   │              │  Sends FCM push           │
│  - streak.reached  │              │  Owns device tokens       │
└────────────────────┘              │  Owns notification log    │
                                    └─────────────┬─────────────┘
                                                  │ HTTPS
                                                  ▼
                                    ┌─────────────────────────┐
                                    │  Firebase FCM           │
                                    │  (free, Google)         │
                                    └─────────────┬───────────┘
                                                  │ push
                                                  ▼
                                             User's phone
```

### Communication Patterns

| Pattern | Where | Why |
|---|---|---|
| Async event (Kafka) | Rails → Spring Boot | Decoupled, Rails doesn't wait |
| Sync REST (HTTP) | Mobile → Spring Boot | Register token, fetch history |
| Outbound HTTP | Spring Boot → FCM | Send the actual push |

### Key Design Decision

Rails never calls Spring Boot directly. Rails publishes events to Kafka and forgets.
Spring Boot reacts. Services don't know about each other — they know about events.

---

## Section 2: Data Model

Spring Boot owns two tables.

### `device_tokens`

```sql
device_tokens
├── id              BIGSERIAL PRIMARY KEY
├── user_id         BIGINT NOT NULL          -- matches Rails user ID, no FK (different DB)
├── fcm_token       VARCHAR(255) NOT NULL UNIQUE
├── platform        VARCHAR(10) NOT NULL     -- 'IOS' or 'ANDROID'
├── created_at      TIMESTAMP NOT NULL
└── updated_at      TIMESTAMP NOT NULL

INDEX on user_id
INDEX on fcm_token
```

One row per device. Token is upserted on each app open (tokens can rotate on reinstall).

### `notifications`

```sql
notifications
├── id              BIGSERIAL PRIMARY KEY
├── user_id         BIGINT NOT NULL
├── event_type      VARCHAR(50) NOT NULL     -- 'WORKOUT_LOGGED', 'STREAK_REACHED', 'GOAL_ACHIEVED'
├── title           VARCHAR(255) NOT NULL
├── body            TEXT NOT NULL
├── status          VARCHAR(20) NOT NULL     -- 'SENT', 'FAILED', 'PENDING'
├── fcm_message_id  VARCHAR(255)             -- ID returned by FCM for debugging
├── sent_at         TIMESTAMP
├── read_at         TIMESTAMP               -- null until user opens notification
└── created_at      TIMESTAMP NOT NULL

INDEX on user_id
INDEX on (user_id, created_at DESC)
```

### Notes

- `user_id` is a logical reference only — no FK constraint across databases (microservice pattern)
- Spring Boot does not store workout data — that stays in Supabase, owned by Rails
- Notification preferences are phase 2

### JPA Entities

```java
@Entity
@Table(name = "device_tokens")
public class DeviceToken {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private Long userId;
    private String fcmToken;
    @Enumerated(EnumType.STRING)
    private Platform platform;  // IOS, ANDROID
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}

@Entity
@Table(name = "notifications")
public class Notification {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private Long userId;
    private String eventType;
    private String title;
    private String body;
    @Enumerated(EnumType.STRING)
    private NotificationStatus status;  // SENT, FAILED, PENDING
    private String fcmMessageId;
    private LocalDateTime sentAt;
    private LocalDateTime createdAt;
}
```

---

## Section 3: Kafka Event Schema

### Topic

`vitalforge.workout.events` — all workout events go to one topic, `event_type` differentiates them.

| Setting | Value | Why |
|---|---|---|
| Topic | `vitalforge.workout.events` | One topic, all workout events |
| Partitions | 3 | Allows parallel consumers later |
| Retention | 7 days | Replay events if service is down |
| Format | JSON | Simple, no Avro schema registry needed at this scale |

### Event Payloads (Rails publishes)

```json
// workout logged
{
  "event_type": "WORKOUT_LOGGED",
  "user_id": 123,
  "workout_id": 456,
  "workout_date": "2026-04-05",
  "total_sets": 12,
  "total_volume": 2400,
  "duration_minutes": 45,
  "occurred_at": "2026-04-05T14:32:00Z"
}

// streak reached
{
  "event_type": "STREAK_REACHED",
  "user_id": 123,
  "streak_days": 7,
  "occurred_at": "2026-04-05T14:32:00Z"
}

// goal achieved (phase 2)
{
  "event_type": "GOAL_ACHIEVED",
  "user_id": 123,
  "goal_id": 789,
  "goal_name": "Bench 200lbs",
  "occurred_at": "2026-04-05T14:32:00Z"
}
```

### Rails Producer (addition to Rails codebase)

```ruby
# app/services/kafka_producer.rb
class KafkaProducer
  def self.publish(topic, payload)
    producer = Rdkafka::Config.new({
      "bootstrap.servers": ENV["KAFKA_BOOTSTRAP_SERVERS"],
      "security.protocol": "sasl_ssl",
      "sasl.username": ENV["KAFKA_API_KEY"],
      "sasl.password": ENV["KAFKA_API_SECRET"]
    }).producer
    producer.produce(topic: topic, payload: payload.to_json).wait
  end
end

# Called from WorkoutsController after save:
KafkaProducer.publish("vitalforge.workout.events", {
  event_type: "WORKOUT_LOGGED",
  user_id: current_user.id,
  workout_id: workout.id,
  workout_date: workout.workout_date,
  total_sets: workout.total_sets,
  total_volume: workout.total_volume,
  duration_minutes: workout.duration_minutes,
  occurred_at: Time.current.iso8601
})
```

### Spring Boot Consumer

```java
@Component
public class WorkoutEventConsumer {

    @KafkaListener(topics = "vitalforge.workout.events", groupId = "notification-service")
    public void consume(String message) {
        WorkoutEvent event = objectMapper.readValue(message, WorkoutEvent.class);

        switch (event.getEventType()) {
            case "WORKOUT_LOGGED"  -> notificationService.handleWorkoutLogged(event);
            case "STREAK_REACHED"  -> notificationService.handleStreakReached(event);
            case "GOAL_ACHIEVED"   -> notificationService.handleGoalAchieved(event);
            default -> log.warn("Unknown event type: {}", event.getEventType());
        }
    }
}
```

`groupId = "notification-service"` tracks consumer offset — if Spring Boot restarts, it resumes where it left off.

---

## Section 4: Kafka Configuration

### Producer (Rails / rdkafka)

```ruby
Rdkafka::Config.new({
  "bootstrap.servers":            ENV["KAFKA_BOOTSTRAP_SERVERS"],
  "security.protocol":            "sasl_ssl",
  "sasl.mechanism":               "PLAIN",
  "sasl.username":                ENV["KAFKA_API_KEY"],
  "sasl.password":                ENV["KAFKA_API_SECRET"],

  # Durability
  "acks":                         "all",       # wait for all in-sync replicas
  "enable.idempotence":           true,        # prevent duplicate messages on retry
  "retries":                      10,

  # Throughput
  "linger.ms":                    5,           # wait 5ms to fill a batch
  "batch.size":                   16384,       # 16KB
  "compression.type":             "snappy",

  # Safety
  "delivery.timeout.ms":          30000,
  "max.in.flight.requests.per.connection": 5
})
```

Key decisions:
- `acks=all` — no silent message loss
- `enable.idempotence=true` — prevents duplicate notifications on producer retry
- `compression.type=snappy` — fast compression, good for Confluent Cloud free tier limits

### Consumer (Spring Boot / spring-kafka)

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: PLAIN
      sasl.jaas.config: >
        org.apache.kafka.common.security.plain.PlainLoginModule required
        username="${KAFKA_API_KEY}" password="${KAFKA_API_SECRET}";
    consumer:
      group-id: notification-service
      auto-offset-reset: earliest       # read from beginning if no committed offset
      enable-auto-commit: false         # manual offset control
      max-poll-records: 10              # small batches — each triggers an FCM HTTP call
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    listener:
      ack-mode: MANUAL_IMMEDIATE        # commit offset only on explicit acknowledge()
      concurrency: 3                    # 3 threads = 1 per partition
```

Key decisions:
- `enable-auto-commit: false` — auto-commit risks silent loss if FCM call fails after commit
- `ack-mode: MANUAL_IMMEDIATE` — offset committed only after FCM confirms delivery
- `concurrency: 3` — matches partition count for maximum parallelism
- `max-poll-records: 10` — prevents poll timeout during slow FCM calls

### Consumer Implementation

```java
@KafkaListener(topics = "vitalforge.workout.events", groupId = "notification-service")
public void consume(String message, Acknowledgment acknowledgment) {
    try {
        WorkoutEvent event = objectMapper.readValue(message, WorkoutEvent.class);
        notificationService.process(event);  // sends FCM, saves to DB
        acknowledgment.acknowledge();        // commit offset only after success
    } catch (Exception e) {
        log.error("Failed to process event: {}", e.getMessage());
        // do NOT acknowledge — Kafka redelivers on next poll
    }
}
```

### Delivery Guarantee: At-Least-Once

Manual commit gives at-least-once delivery. A duplicate notification (FCM succeeds, crash before ack) is acceptable. Guard against duplicate DB records with a unique constraint:

```sql
ALTER TABLE notifications ADD CONSTRAINT unique_user_event
  UNIQUE (user_id, event_type, workout_id);
```

## Section 5: REST API

### Endpoints

```
POST   /api/v1/devices/token              — register FCM token (on app open)
DELETE /api/v1/devices/token              — unregister token (on logout)
GET    /api/v1/notifications/{userId}     — fetch notification history (paginated)
PATCH  /api/v1/notifications/{id}/read   — mark notification as read
GET    /actuator/health                   — health check (Spring Boot Actuator)
```

### 1. Register Device Token

Upserts — handles token rotation automatically.

```json
POST /api/v1/devices/token
{ "userId": 123, "fcmToken": "dGhpcyBpcyBh...", "platform": "IOS" }

200 OK
{ "id": 1, "userId": 123, "platform": "IOS", "createdAt": "2026-04-05T14:32:00Z" }
```

### 2. Unregister Device Token

Called on logout to prevent notifications to logged-out devices.

```json
DELETE /api/v1/devices/token
{ "userId": 123, "fcmToken": "dGhpcyBpcyBh..." }

204 No Content
```

### 3. Notification History (paginated)

```
GET /api/v1/notifications/123?page=0&size=20

200 OK
{
  "content": [
    {
      "id": 1,
      "eventType": "WORKOUT_LOGGED",
      "title": "Great workout! 💪",
      "body": "You logged 12 sets and 2,400 lbs today.",
      "status": "SENT",
      "sentAt": "2026-04-05T14:32:00Z"
    }
  ],
  "page": 0, "size": 20, "totalElements": 45, "totalPages": 3
}
```

Spring Data JPA `Pageable` handles SQL `LIMIT`/`OFFSET` automatically.

### 4. Mark As Read

Requires adding `read_at TIMESTAMP` column to notifications table.

```
PATCH /api/v1/notifications/1/read
200 OK — updated notification object
```

### Authentication: V1

Shared API key via `X-API-Key` header. Same secret stored as environment variable in both Railway services. JWT is the natural V2 upgrade.

### Controller

```java
@RestController
@RequestMapping("/api/v1")
public class NotificationController {

    @PostMapping("/devices/token")
    public ResponseEntity<DeviceTokenResponse> registerToken(
            @RequestBody RegisterTokenRequest request) {
        DeviceToken token = deviceTokenService.upsert(request);
        return ResponseEntity.ok(DeviceTokenResponse.from(token));
    }

    @DeleteMapping("/devices/token")
    public ResponseEntity<Void> unregisterToken(
            @RequestBody UnregisterTokenRequest request) {
        deviceTokenService.delete(request.getUserId(), request.getFcmToken());
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/notifications/{userId}")
    public ResponseEntity<Page<NotificationResponse>> getNotifications(
            @PathVariable Long userId,
            @PageableDefault(size = 20, sort = "createdAt",
                             direction = Sort.Direction.DESC) Pageable pageable) {
        return ResponseEntity.ok(
            notificationService.findByUserId(userId, pageable)
                               .map(NotificationResponse::from));
    }

    @PatchMapping("/notifications/{id}/read")
    public ResponseEntity<NotificationResponse> markRead(@PathVariable Long id) {
        return ResponseEntity.ok(
            NotificationResponse.from(notificationService.markRead(id)));
    }
}
```

---

## Section 6: Tech Stack

**Spring Boot:** 3.3.x | **Java:** 21 | **Build:** Maven

### Core Dependencies

| Dependency | Purpose |
|---|---|
| `spring-boot-starter-web` | Embedded Tomcat, REST controllers, Jackson JSON |
| `spring-kafka` | `@KafkaListener`, consumer config, manual ack |
| `spring-boot-starter-data-jpa` | Hibernate ORM, Spring Data repositories |
| `postgresql` | JDBC driver for Supabase Postgres |
| `flyway-core` + `flyway-database-postgresql` | Versioned schema migrations |
| `spring-boot-starter-validation` | `@Valid`, `@NotNull`, `@NotBlank` on record DTOs |
| `spring-boot-starter-actuator` | `/actuator/health` — Railway health checks |
| `firebase-admin` 9.3.0 | Official Google SDK for FCM delivery |
| `lombok` | `@Slf4j`, `@RequiredArgsConstructor`, `@Builder` |

### Test Dependencies

| Dependency | Purpose |
|---|---|
| `spring-boot-starter-test` | JUnit 5 + Mockito + AssertJ |
| `spring-kafka-test` | `@EmbeddedKafka` for lightweight consumer tests |
| `testcontainers` (postgresql + kafka) | Real containers for integration tests |

### Key application.yml settings

```yaml
spring:
  threads:
    virtual:
      enabled: true           # Java 21 virtual threads

  jpa:
    hibernate:
      ddl-auto: validate      # Flyway owns schema — Hibernate only validates

  kafka:
    consumer:
      group-id: notification-service
      auto-offset-reset: earliest
      enable-auto-commit: false
    listener:
      ack-mode: MANUAL_IMMEDIATE
      concurrency: 3

management:
  endpoints:
    web:
      exposure:
        include: health       # health endpoint only in prod
```

### Intentionally excluded

| Excluded | Reason |
|---|---|
| Spring Security | `ApiKeyFilter` handles V1 auth manually |
| Redis | No caching needed at this scale |
| MapStruct | Manual mapping sufficient for two entities |
| OpenAPI/Swagger | Phase 2 |
| Micrometer/Prometheus | Phase 2 observability |

---

## Section 7: Local Dev Setup

### docker-compose.yml

```yaml
version: '3.8'
services:
  postgres:
    image: postgres:16-alpine
    container_name: vitalforge-notifications-db
    environment:
      POSTGRES_DB: vitalforge_notifications
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

  kafka:
    image: bitnami/kafka:3.7         # KRaft mode — no Zookeeper needed
    container_name: vitalforge-kafka
    environment:
      KAFKA_CFG_NODE_ID: 1
      KAFKA_CFG_PROCESS_ROLES: broker,controller
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: true
    ports:
      - "9092:9092"

volumes:
  postgres_data:
```

KRaft mode = no Zookeeper. Kafka 3.3+ manages its own metadata — simpler, faster to start locally.

### application-local.yml

```yaml
spring:
  jpa:
    show-sql: true
  kafka:
    properties:
      security.protocol: PLAINTEXT   # No SASL locally
logging:
  level:
    com.vitalforge: DEBUG
```

### Local workflow

```bash
docker-compose up -d          # start Postgres + Kafka
./mvnw spring-boot:run        # start Spring Boot on :8080
docker-compose down           # stop when done
```

---

## Section 8: Deployment (Railway)

### Dockerfile

```dockerfile
# Stage 1: build
FROM eclipse-temurin:21-jdk-alpine AS builder
WORKDIR /app
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw dependency:go-offline -q
COPY src ./src
RUN ./mvnw clean package -DskipTests -q

# Stage 2: run (JRE only — ~200MB vs ~600MB)
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

### railway.toml

```toml
[build]
builder = "dockerfile"
dockerfilePath = "Dockerfile"

[deploy]
healthcheckPath = "/actuator/health"
healthcheckTimeout = 30
restartPolicyType = "on_failure"
```

### Railway environment variables

```bash
DATABASE_URL=jdbc:postgresql://db.<project-ref>.supabase.co:5432/postgres  # direct connection — NOT the pooled port 6543
DATABASE_USERNAME=postgres
DATABASE_PASSWORD=<from Supabase dashboard>
KAFKA_BOOTSTRAP_SERVERS=<from Confluent Cloud>
KAFKA_API_KEY=<from Confluent Cloud>
KAFKA_API_SECRET=<from Confluent Cloud>
FIREBASE_CREDENTIALS_JSON=<base64 encoded service account JSON>
API_KEY=<strong random secret>
SPRING_PROFILES_ACTIVE=production
PORT=8080
```

### One-time setup steps

**Supabase:**
1. `supabase.com` → New project → `vitalforge-notifications`
2. Settings → Database → Connection string → select **URI** tab
3. Use the **direct connection** (port 5432) — NOT the pooled connection (port 6543)
   - pgBouncer transaction-mode pooling breaks Hibernate prepared statements
4. Copy URI → set as `DATABASE_URL` in Railway env vars

**Confluent Cloud:**
1. `confluent.cloud` → New cluster → Basic (free)
2. Create topic: `vitalforge.workout.events` (3 partitions, 7-day retention)
3. Create API key → copy bootstrap URL, key, secret
4. Set same KAFKA_* vars in Rails Railway service too

**Firebase:**
1. `console.firebase.google.com` → New project → vitalforge-notifications
2. Project settings → Service accounts → Generate new private key
3. Base64 encode: `cat firebase-service-account.json | base64`
4. Paste as `FIREBASE_CREDENTIALS_JSON` — never commit the JSON to git

### Deployment flow

```
git push → Railway builds Docker image
         → Flyway runs migrations
         → Spring Boot starts
         → Railway polls /actuator/health
         → Service marked live
```
