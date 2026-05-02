# CLAUDE.md

This file provides guidance to Claude Code when working with the VitalForge Notification Service.

## Commands

```bash
# Development
./mvnw spring-boot:run                  # Start the service (port 8080)
./mvnw spring-boot:run -Dspring-boot.run.profiles=local  # Run with local profile

# Build
./mvnw clean package                    # Build JAR
./mvnw clean package -DskipTests        # Build without running tests

# Testing
./mvnw test                             # Run all tests
./mvnw test -Dtest=WorkoutEventConsumerTest  # Run a specific test class

# Docker (local dev)
docker-compose up -d                    # Start Kafka + PostgreSQL locally
docker-compose down                     # Stop all containers
docker-compose logs -f kafka            # Tail Kafka logs
```

## Environment Variables

Copy `.env.example` to `.env` for local dev. Required variables:

```bash
# Database (Supabase in prod, local Docker in dev)
# IMPORTANT: Use direct connection (port 5432) NOT pooled (port 6543)
# pgBouncer's transaction-mode pooling breaks Hibernate prepared statements
DATABASE_URL=jdbc:postgresql://localhost:5432/vitalforge_notifications
DATABASE_USERNAME=postgres
DATABASE_PASSWORD=postgres

# Kafka (Confluent Cloud in prod, local Docker in dev)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_API_KEY=                          # Confluent Cloud only
KAFKA_API_SECRET=                       # Confluent Cloud only

# Firebase FCM
FIREBASE_CREDENTIALS_JSON=             # Service account JSON (base64 encoded in prod)

# Service auth
API_KEY=                               # Shared secret — mobile app sends as X-API-Key header

# Spring profile
SPRING_PROFILES_ACTIVE=local           # local | production
```

## Architecture

**Stack:** Java 21, Spring Boot 3.x, Spring Kafka, Spring Data JPA, PostgreSQL, Firebase Admin SDK
**Hosting:** Railway (app), Supabase (Postgres), Confluent Cloud (Kafka)
**Communication:**
- Async: consumes Kafka events from Rails (`vitalforge.workout.events` topic)
- Sync: exposes REST API consumed directly by React Native mobile app
- Outbound: calls Firebase FCM API to deliver push notifications

```
Rails (Railway) → Kafka (Confluent Cloud) → Spring Boot → FCM → User's phone
React Native → Spring Boot REST API (device token registration, notification history)
```

## Package Structure

```
src/main/java/com/vitalforge/notification/
├── config/
│   ├── KafkaConfig.java          # Consumer factory, concurrency=3
│   ├── FirebaseConfig.java       # FCM client initialization
│   └── SecurityConfig.java      # API key filter
├── consumer/
│   └── WorkoutEventConsumer.java # @KafkaListener — entry point for all events
├── controller/
│   └── NotificationController.java  # REST endpoints
├── service/
│   ├── NotificationService.java  # Core logic: handle events, build messages
│   └── FcmService.java           # FCM API calls
├── repository/
│   ├── DeviceTokenRepository.java
│   └── NotificationRepository.java
├── model/
│   ├── DeviceToken.java          # JPA entity
│   ├── Notification.java         # JPA entity
│   └── Platform.java             # Enum: IOS, ANDROID
├── dto/
│   ├── WorkoutEvent.java         # Kafka event payload (deserialized from JSON)
│   ├── RegisterTokenRequest.java
│   └── NotificationResponse.java
└── NotificationServiceApplication.java
```

## Key Design Decisions

**Kafka offset management:** Manual commit (`ack-mode: MANUAL_IMMEDIATE`). Offset is committed only after FCM confirms delivery. Do not change to auto-commit — silent notification loss is the consequence.

**Delivery guarantee:** At-least-once. Duplicates are prevented by a unique DB constraint on `(user_id, event_type, workout_id)` and a pre-send idempotency check in `NotificationService`.

**Virtual threads:** Enabled (`spring.threads.virtual.enabled=true`). Allows Kafka consumer threads to block cheaply on FCM HTTP calls without OS thread exhaustion.

**Consumer concurrency:** 3 threads matching 3 Kafka partitions. Do not exceed partition count — extra threads sit idle.

**Auth:** V1 uses a shared `X-API-Key` header validated by `ApiKeyFilter`. JWT is the planned V2 upgrade.

**Cross-service user reference:** `user_id` is a logical reference to Rails users — no FK constraint. Spring Boot trusts user IDs from Kafka events (published by Rails) and from authenticated mobile requests.

## Database

Spring Boot owns two tables — it does NOT store workout data (that stays in Supabase/Rails):
- `device_tokens` — FCM token per user per device, upserted on each app open
- `notifications` — audit log of every notification attempt (SENT, FAILED, PENDING)

Migrations managed by **Flyway**. Migration files live in `src/main/resources/db/migration/` named `V1__description.sql`.

## Testing Approach

- **Unit tests:** JUnit 5 + Mockito — test `NotificationService` and `FcmService` with mocked dependencies
- **Integration tests:** `@SpringBootTest` + Testcontainers (real Postgres + real Kafka in Docker)
- **Kafka tests:** `@EmbeddedKafka` for consumer tests without full Testcontainers overhead

## Conventions

### Layered Architecture Rules

**Controller layer** — HTTP concerns only:
- Route requests, set status codes, map request/response
- Validate inputs with `@Valid` on method parameters
- Delegate ALL business logic to the service layer — no logic in controllers
- Return `ResponseEntity<DTO>` explicitly — never return entities directly
- Never access repositories directly from a controller
- Max 5-10 lines per method — if it's longer, logic belongs in the service

**Service layer** — business logic and orchestration:
- One service per business capability (`NotificationService`, not `NotificationAndDeliveryAndAuditService`)
- Mark state-changing methods `@Transactional`, read-only methods `@Transactional(readOnly = true)`
- Throw custom domain exceptions — never return `null` or error codes
- Call repositories for data, other services for cross-cutting concerns

**Repository layer** — data access only:
- No business logic — just persistence and retrieval
- Use Spring Data derived query methods where possible (`findByUserId`, `existsByFcmToken`)
- Use `@Query` for complex queries — explicit JPQL preferred over native SQL
- Method names describe intent: `findBy*`, `deleteBy*`, `existsBy*`, `countBy*`

---

### Dependency Injection

Always use constructor injection — never field injection:

```java
// CORRECT
@Service
@RequiredArgsConstructor   // Lombok generates constructor for all final fields
public class NotificationService {
    private final NotificationRepository notificationRepository;
    private final FcmService fcmService;
}

// WRONG — never do this
@Service
public class NotificationService {
    @Autowired
    private NotificationRepository notificationRepository;
}
```

**Why:** Field injection makes classes hard to unit test (requires Spring context), hides dependencies, and allows mutation after construction.

---

### Java 21 Features

**Records for DTOs** — use records for all request/response objects:
```java
public record RegisterTokenRequest(
    @NotNull Long userId,
    @NotBlank String fcmToken,
    @NotNull Platform platform
) {}

public record NotificationResponse(
    Long id,
    String title,
    String body,
    String status,
    LocalDateTime sentAt
) {}
```
Records are immutable, generate `equals`/`hashCode`/`toString` automatically, and eliminate boilerplate.

**Switch expressions** for event routing — exhaustive, no fall-through:
```java
return switch (event.getEventType()) {
    case "WORKOUT_LOGGED"  -> buildWorkoutMessage(event);
    case "STREAK_REACHED"  -> buildStreakMessage(event);
    case "GOAL_ACHIEVED"   -> buildGoalMessage(event);
    default -> {
        log.warn("Unknown event type: {}", event.getEventType());
        yield null;
    }
};
```

**`Optional` over null** — never return null from service methods:
```java
public Optional<DeviceToken> findTokenByUser(Long userId) {
    return deviceTokenRepository.findByUserId(userId);
}
```

---

### Exception Handling

Define a custom exception hierarchy — every exception knows its HTTP status:

```java
public abstract class DomainException extends RuntimeException {
    public abstract HttpStatus getHttpStatus();
    public abstract String getErrorCode();
}

public class DeviceTokenNotFoundException extends DomainException {
    public DeviceTokenNotFoundException(Long userId) {
        super("No device token found for user: " + userId);
    }
    public HttpStatus getHttpStatus() { return HttpStatus.NOT_FOUND; }
    public String getErrorCode() { return "DEVICE_TOKEN_NOT_FOUND"; }
}
```

Handle globally with `@RestControllerAdvice` — never duplicate error handling across controllers:
```java
@RestControllerAdvice
public class GlobalExceptionHandler {
    @ExceptionHandler(DomainException.class)
    public ResponseEntity<ErrorResponse> handleDomain(DomainException ex) {
        log.warn("Domain error: {}", ex.getErrorCode());
        return ResponseEntity.status(ex.getHttpStatus())
            .body(new ErrorResponse(ex.getErrorCode(), ex.getMessage()));
    }
}
```

---

### Naming Conventions

| Type | Pattern | Example |
|---|---|---|
| Controllers | `XyzController` | `NotificationController` |
| Services | `XyzService` | `NotificationService`, `FcmService` |
| Repositories | `XyzRepository` | `DeviceTokenRepository` |
| JPA Entities | noun | `Notification`, `DeviceToken` |
| Records (DTOs) | purpose + suffix | `RegisterTokenRequest`, `NotificationResponse` |
| Kafka events | noun + `Event` | `WorkoutEvent` |
| Enums | noun | `Platform`, `NotificationStatus` |
| Config classes | `XyzConfig` | `KafkaConfig`, `FirebaseConfig` |
| Query methods | `findBy*`, `existsBy*` | `findByUserId`, `existsByFcmToken` |
| Boolean methods | `is*`, `has*`, `can*` | `isExpired()`, `hasToken()` |

**Test method naming:** `methodName_StateUnderTest_ExpectedBehavior`
```java
void handleWorkoutLogged_ValidEvent_SendsFcmNotification()
void handleWorkoutLogged_NoDeviceToken_LogsWarningAndSkips()
void registerToken_ExistingToken_Upserts()
```

---

### Lombok Usage

| Annotation | Use on |
|---|---|
| `@RequiredArgsConstructor` | All `@Service`, `@Component`, `@RestController` classes |
| `@Slf4j` | Every class that logs |
| `@Data` | Mutable JPA entities |
| `@Builder` | Test fixtures, complex object construction |
| `@NoArgsConstructor` | JPA entities (required by Hibernate) |
| `@AllArgsConstructor` | JPA entities (used with `@NoArgsConstructor`) |

Never use `@Data` on JPA entities with relationships — it causes infinite recursion in `toString`/`hashCode`. Use `@Getter`/`@Setter` explicitly instead.

---

### OOP Principles in Practice

**Single Responsibility** — if you have to use "and" to describe a class, split it:
- `NotificationService` — builds and persists notifications
- `FcmService` — sends to Firebase
- Not: `NotificationAndFcmService`

**Tell, Don't Ask** — tell objects what to do, don't extract their internals to decide:
```java
// WRONG — asking for internals
if (notification.getStatus().equals("SENT")) { ... }

// CORRECT — tell the object
notification.markAsSent();
```

**Depend on abstractions** — inject interfaces, not concrete classes:
```java
// CORRECT — FcmService could be swapped for a mock or stub
private final NotificationSender notificationSender;  // interface

// WRONG — locked to Firebase implementation
private final FirebaseMessaging firebaseMessaging;
```

---

### Logging

Use `@Slf4j` on every class. Log user_id and event_type on every Kafka event consumed:

```java
log.info("Consumed event: type={}, userId={}", event.getEventType(), event.getUserId());
log.debug("Looking up device token for userId={}", event.getUserId());
log.warn("No device token found, skipping: userId={}", event.getUserId());
log.error("FCM delivery failed: userId={}, reason={}", event.getUserId(), e.getMessage(), e);
```

| Level | Use for |
|---|---|
| `DEBUG` | Detailed diagnostic info (token lookups, DB queries) |
| `INFO` | Significant events (event consumed, notification sent) |
| `WARN` | Skipped operations, retries, missing data |
| `ERROR` | Failures — always pass the exception as the last argument |

Never log FCM tokens, API keys, or user PII.

---

### General Rules

- All timestamps stored and returned as `LocalDateTime` in UTC
- Flyway for all schema changes — never modify DB schema directly or use `spring.jpa.hibernate.ddl-auto=update` in production
- `@Transactional` on service methods that write — not on controllers or repositories
- Use `ResponseEntity` status codes semantically: `201 CREATED` for POST, `204 NO CONTENT` for DELETE, `404 NOT FOUND` for missing resources
- Validate at the boundary (controller DTOs) — trust internal service-to-service calls
