# VitalForge Notification Service Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Spring Boot microservice that consumes Kafka workout events from Rails and sends Firebase push notifications to the React Native mobile app.

**Architecture:** Rails publishes workout events to a Confluent Cloud Kafka topic. Spring Boot consumes them with manual offset commit (at-least-once delivery), looks up the user's FCM device token, and calls Firebase FCM to deliver a push notification. The service also exposes a REST API for the mobile app to register device tokens and fetch notification history.

**Tech Stack:** Java 21, Spring Boot 3.3.x, Spring Kafka, Spring Data JPA, PostgreSQL (Supabase), Firebase Admin SDK 9.3.0, Flyway, Lombok, JUnit 5, Mockito, Testcontainers, Docker, Railway

---

## File Map

```
vital-forge-notification-service-v1/
├── pom.xml
├── Dockerfile
├── docker-compose.yml
├── railway.toml
├── .env.example
├── .gitignore
├── src/
│   ├── main/
│   │   ├── java/com/vitalforge/notification/
│   │   │   ├── NotificationServiceApplication.java
│   │   │   ├── config/
│   │   │   │   ├── KafkaConfig.java              # Consumer factory, concurrency=3
│   │   │   │   ├── FirebaseConfig.java           # FCM client init from env var
│   │   │   │   └── ApiKeyFilter.java             # X-API-Key header validation
│   │   │   ├── consumer/
│   │   │   │   └── WorkoutEventConsumer.java     # @KafkaListener, manual ack
│   │   │   ├── controller/
│   │   │   │   └── NotificationController.java   # REST endpoints
│   │   │   ├── service/
│   │   │   │   ├── NotificationService.java      # Core logic, idempotency check
│   │   │   │   └── FcmService.java               # Firebase API calls
│   │   │   ├── repository/
│   │   │   │   ├── DeviceTokenRepository.java
│   │   │   │   └── NotificationRepository.java
│   │   │   ├── model/
│   │   │   │   ├── DeviceToken.java              # JPA entity
│   │   │   │   ├── Notification.java             # JPA entity
│   │   │   │   ├── Platform.java                 # Enum: IOS, ANDROID
│   │   │   │   └── NotificationStatus.java       # Enum: PENDING, SENT, FAILED
│   │   │   ├── dto/
│   │   │   │   ├── WorkoutEvent.java             # Kafka payload (record)
│   │   │   │   ├── RegisterTokenRequest.java     # POST /devices/token (record)
│   │   │   │   ├── UnregisterTokenRequest.java   # DELETE /devices/token (record)
│   │   │   │   ├── DeviceTokenResponse.java      # POST /devices/token response (record)
│   │   │   │   └── NotificationResponse.java     # GET /notifications response (record)
│   │   │   └── exception/
│   │   │       ├── DomainException.java          # Abstract base exception
│   │   │       ├── DeviceTokenNotFoundException.java
│   │   │       ├── NotificationNotFoundException.java
│   │   │       └── GlobalExceptionHandler.java   # @RestControllerAdvice
│   │   └── resources/
│   │       ├── application.yml
│   │       ├── application-local.yml
│   │       └── db/migration/
│   │           ├── V1__create_device_tokens.sql
│   │           └── V2__create_notifications.sql
│   └── test/
│       ├── java/com/vitalforge/notification/
│       │   ├── service/
│       │   │   ├── NotificationServiceTest.java
│       │   │   └── FcmServiceTest.java
│       │   ├── controller/
│       │   │   └── NotificationControllerTest.java
│       │   ├── consumer/
│       │   │   └── WorkoutEventConsumerTest.java
│       │   └── integration/
│       │       └── NotificationIntegrationTest.java
│       └── resources/
│           └── application-test.yml

# Rails addition (vital-forge-v1):
vital-forge-v1/
└── app/services/
    └── kafka_producer.rb                         # New: publishes workout events
```

---

## Chunk 1: Foundation

> Scaffold the project, set up Docker, Flyway migrations, JPA entities, and repositories. No business logic yet — just the skeleton with a working database connection.

---

### Task 1: Generate project scaffold

**Files:**
- Create: `pom.xml`
- Create: `src/main/java/com/vitalforge/notification/NotificationServiceApplication.java`
- Create: `.gitignore`

- [ ] **Step 1: Generate project from Spring Initializr**

Visit `start.spring.io` with these settings, download and unzip into `vital-forge-notification-service-v1/`:
```
Project:      Maven
Language:     Java
Spring Boot:  3.3.5
Group:        com.vitalforge
Artifact:     notification
Java:         21
Dependencies: Spring Web, Spring Data JPA, Spring Kafka,
              Spring Boot Actuator, Validation, Lombok, Flyway Migration,
              PostgreSQL Driver, Spring Boot DevTools
```

Or generate manually — replace the contents of `pom.xml` with:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.4.5</version>
        <!-- Bumped from 3.3.5 — verify latest patch at start.spring.io before scaffolding -->
    </parent>

    <groupId>com.vitalforge</groupId>
    <artifactId>notification</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <name>notification</name>
    <description>VitalForge Notification Service</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>org.flywaydb</groupId>
            <artifactId>flyway-core</artifactId>
        </dependency>
        <dependency>
            <groupId>org.flywaydb</groupId>
            <artifactId>flyway-database-postgresql</artifactId>
        </dependency>
        <dependency>
            <groupId>com.google.firebase</groupId>
            <artifactId>firebase-admin</artifactId>
            <version>9.3.0</version>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>

        <!-- Test -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>postgresql</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <excludes>
                        <exclude>
                            <groupId>org.projectlombok</groupId>
                            <artifactId>lombok</artifactId>
                        </exclude>
                    </excludes>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 2: Create main application class**

Create `src/main/java/com/vitalforge/notification/NotificationServiceApplication.java`:

```java
package com.vitalforge.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class NotificationServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
```

- [ ] **Step 3: Create `.gitignore`**

```
target/
*.class
*.jar
.env
firebase-service-account.json
*.tfvars
.terraform/
.DS_Store
*.iml
.idea/
```

- [ ] **Step 4: Commit**

```bash
git init
git add pom.xml src/ .gitignore CLAUDE.md docs/
git commit -m "feat: scaffold Spring Boot notification service"
```

---

### Task 2: Docker and local dev setup

**Files:**
- Create: `docker-compose.yml`
- Create: `.env.example`
- Create: `Dockerfile`
- Create: `railway.toml`

- [ ] **Step 1: Create `docker-compose.yml`**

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
    image: bitnami/kafka:3.7
    container_name: vitalforge-kafka
    environment:
      KAFKA_CFG_NODE_ID: 1
      KAFKA_CFG_PROCESS_ROLES: broker,controller
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
    ports:
      - "9092:9092"

volumes:
  postgres_data:
```

- [ ] **Step 2: Create `.env.example`**

```bash
DATABASE_URL=jdbc:postgresql://localhost:5432/vitalforge_notifications
DATABASE_USERNAME=postgres
DATABASE_PASSWORD=postgres

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_API_KEY=
KAFKA_API_SECRET=

FIREBASE_CREDENTIALS_JSON=

API_KEY=local-dev-api-key
SPRING_PROFILES_ACTIVE=local
```

- [ ] **Step 3: Create `Dockerfile`**

```dockerfile
FROM eclipse-temurin:21-jdk-alpine AS builder
WORKDIR /app
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw dependency:go-offline -q
COPY src ./src
RUN ./mvnw clean package -DskipTests -q

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

- [ ] **Step 4: Create `railway.toml`**

```toml
[build]
builder = "dockerfile"
dockerfilePath = "Dockerfile"

[deploy]
healthcheckPath = "/actuator/health"
healthcheckTimeout = 30
restartPolicyType = "on_failure"
```

- [ ] **Step 5: Start Docker and verify**

```bash
docker-compose up -d
docker-compose ps
```

Expected: both `vitalforge-notifications-db` and `vitalforge-kafka` show `running`.

- [ ] **Step 6: Commit**

```bash
git add docker-compose.yml .env.example Dockerfile railway.toml
git commit -m "feat: add Docker local dev setup and Railway deployment config"
```

---

### Task 3: Application configuration

**Files:**
- Create: `src/main/resources/application.yml`
- Create: `src/main/resources/application-local.yml`
- Create: `src/test/resources/application-test.yml`

- [ ] **Step 1: Create `application.yml`**

```yaml
spring:
  application:
    name: vitalforge-notification-service

  threads:
    virtual:
      enabled: true

  datasource:
    url: ${DATABASE_URL}
    username: ${DATABASE_USERNAME}
    password: ${DATABASE_PASSWORD}
    hikari:
      maximum-pool-size: 5
      minimum-idle: 2

  jpa:
    hibernate:
      ddl-auto: validate
    show-sql: false
    properties:
      hibernate:
        dialect: org.hibernate.dialect.PostgreSQLDialect
        format_sql: true

  flyway:
    enabled: true
    locations: classpath:db/migration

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
      auto-offset-reset: earliest
      enable-auto-commit: false
      max-poll-records: 10
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    listener:
      ack-mode: MANUAL_IMMEDIATE
      concurrency: 3

management:
  endpoints:
    web:
      exposure:
        include: health

server:
  port: ${PORT:8080}

app:
  api-key: ${API_KEY}
```

- [ ] **Step 2: Create `application-local.yml`**

```yaml
spring:
  jpa:
    show-sql: true
  kafka:
    bootstrap-servers: localhost:9092
    properties:
      security.protocol: PLAINTEXT
      sasl.mechanism: ""
      sasl.jaas.config: ""

logging:
  level:
    com.vitalforge: DEBUG
    org.springframework.kafka: INFO
```

- [ ] **Step 3: Create `application-test.yml`**

```yaml
spring:
  jpa:
    show-sql: false
  flyway:
    enabled: true
  kafka:
    properties:
      security.protocol: PLAINTEXT

app:
  api-key: test-api-key
```

- [ ] **Step 4: Commit**

```bash
git add src/main/resources/ src/test/resources/
git commit -m "feat: add application configuration for local, test, and production profiles"
```

---

### Task 4: Flyway database migrations

**Files:**
- Create: `src/main/resources/db/migration/V1__create_device_tokens.sql`
- Create: `src/main/resources/db/migration/V2__create_notifications.sql`

- [ ] **Step 1: Create V1 migration**

Create `src/main/resources/db/migration/V1__create_device_tokens.sql`:

```sql
CREATE TABLE device_tokens (
    id          BIGSERIAL PRIMARY KEY,
    user_id     BIGINT        NOT NULL,
    fcm_token   VARCHAR(255)  NOT NULL,
    platform    VARCHAR(10)   NOT NULL,
    created_at  TIMESTAMP     NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP     NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_device_tokens_fcm_token ON device_tokens (fcm_token);
CREATE INDEX idx_device_tokens_user_id ON device_tokens (user_id);
```

- [ ] **Step 2: Create V2 migration**

Create `src/main/resources/db/migration/V2__create_notifications.sql`:

```sql
CREATE TABLE notifications (
    id             BIGSERIAL     PRIMARY KEY,
    user_id        BIGINT        NOT NULL,
    event_type     VARCHAR(50)   NOT NULL,
    workout_id     BIGINT,                  -- NULL for non-workout events (STREAK_REACHED, GOAL_ACHIEVED)
    title          VARCHAR(255)  NOT NULL,
    body           TEXT          NOT NULL,
    status         VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
    fcm_message_id VARCHAR(255),
    sent_at        TIMESTAMP,
    read_at        TIMESTAMP,
    created_at     TIMESTAMP     NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notifications_user_id ON notifications (user_id);
CREATE INDEX idx_notifications_user_id_created_at ON notifications (user_id, created_at DESC);
-- Idempotency guard: prevents duplicate notifications for the same workout event.
-- workout_id is nullable — UNIQUE constraints in Postgres treat NULL as distinct, so
-- non-workout events (streak, goal) can coexist without violating this constraint.
-- TRADEOFF: this means duplicate STREAK_REACHED events for the same user are not
-- caught by the DB constraint alone — the service layer must guard those separately.
ALTER TABLE notifications ADD CONSTRAINT uq_notifications_idempotency
    UNIQUE (user_id, event_type, workout_id);
```

> **Fix applied — workout_id column added.**
> **Upside:** Migration no longer fails; idempotency constraint is now valid.
> **Tradeoff:** `workout_id` is nullable (correct — streak/goal events have no workout ID), but Postgres treats two NULLs as distinct in a UNIQUE constraint, so the DB alone does not deduplicate non-workout events. The service layer must check for existing notifications before inserting for those event types.

- [ ] **Step 3: Run migrations and verify**

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

Expected output includes:
```
Flyway: Migrating schema "public" to version 1 - create device tokens
Flyway: Migrating schema "public" to version 2 - create notifications
Flyway: Successfully applied 2 migrations
```

Stop the app with Ctrl+C.

- [ ] **Step 4: Commit**

```bash
git add src/main/resources/db/
git commit -m "feat: add Flyway migrations for device_tokens and notifications tables"
```

---

### Task 5: JPA entities and enums

**Files:**
- Create: `src/main/java/com/vitalforge/notification/model/Platform.java`
- Create: `src/main/java/com/vitalforge/notification/model/NotificationStatus.java`
- Create: `src/main/java/com/vitalforge/notification/model/DeviceToken.java`
- Create: `src/main/java/com/vitalforge/notification/model/Notification.java`

- [ ] **Step 1: Create `Platform.java`**

```java
package com.vitalforge.notification.model;

public enum Platform {
    IOS, ANDROID
}
```

- [ ] **Step 2: Create `NotificationStatus.java`**

```java
package com.vitalforge.notification.model;

public enum NotificationStatus {
    PENDING, SENT, FAILED
}
```

- [ ] **Step 3: Create `DeviceToken.java`**

```java
package com.vitalforge.notification.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "device_tokens")
@Getter
@Setter
@NoArgsConstructor
public class DeviceToken {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Column(name = "fcm_token", nullable = false, unique = true)
    private String fcmToken;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private Platform platform;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;

    public DeviceToken(Long userId, String fcmToken, Platform platform) {
        this.userId = userId;
        this.fcmToken = fcmToken;
        this.platform = platform;
        this.createdAt = LocalDateTime.now();
        this.updatedAt = LocalDateTime.now();
    }

    public void updateToken(String newFcmToken, Platform platform) {
        this.fcmToken = newFcmToken;
        this.platform = platform;
        this.updatedAt = LocalDateTime.now();
    }
}
```

- [ ] **Step 4: Create `Notification.java`**

```java
package com.vitalforge.notification.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "notifications")
@Getter
@Setter
@NoArgsConstructor
public class Notification {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Column(name = "event_type", nullable = false, length = 50)
    private String eventType;

    @Column(nullable = false)
    private String title;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String body;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private NotificationStatus status = NotificationStatus.PENDING;

    @Column(name = "fcm_message_id")
    private String fcmMessageId;

    @Column(name = "sent_at")
    private LocalDateTime sentAt;

    @Column(name = "read_at")
    private LocalDateTime readAt;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    public Notification(Long userId, String eventType, String title, String body) {
        this.userId = userId;
        this.eventType = eventType;
        this.title = title;
        this.body = body;
        this.status = NotificationStatus.PENDING;
        this.createdAt = LocalDateTime.now();
    }

    public void markSent(String fcmMessageId) {
        this.fcmMessageId = fcmMessageId;
        this.status = NotificationStatus.SENT;
        this.sentAt = LocalDateTime.now();
    }

    public void markFailed() {
        this.status = NotificationStatus.FAILED;
    }

    public void markRead() {
        this.readAt = LocalDateTime.now();
    }
}
```

- [ ] **Step 5: Verify app starts with entities**

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

Expected: `Started NotificationServiceApplication` — no Hibernate validation errors.

Stop with Ctrl+C.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/vitalforge/notification/model/
git commit -m "feat: add JPA entities DeviceToken and Notification with domain methods"
```

---

### Task 6: Repositories

**Files:**
- Create: `src/main/java/com/vitalforge/notification/repository/DeviceTokenRepository.java`
- Create: `src/main/java/com/vitalforge/notification/repository/NotificationRepository.java`

- [ ] **Step 1: Write failing repository tests**

Create `src/test/java/com/vitalforge/notification/repository/DeviceTokenRepositoryTest.java`:

```java
package com.vitalforge.notification.repository;

import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Platform;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ActiveProfiles("test")
class DeviceTokenRepositoryTest {

    @Autowired
    private DeviceTokenRepository repository;

    @Test
    void findByUserId_ExistingUser_ReturnsToken() {
        DeviceToken token = new DeviceToken(123L, "test-fcm-token", Platform.IOS);
        repository.save(token);

        Optional<DeviceToken> found = repository.findByUserId(123L);

        assertThat(found).isPresent();
        assertThat(found.get().getFcmToken()).isEqualTo("test-fcm-token");
    }

    @Test
    void findByUserId_NonExistentUser_ReturnsEmpty() {
        Optional<DeviceToken> found = repository.findByUserId(999L);
        assertThat(found).isEmpty();
    }

    @Test
    void existsByFcmToken_ExistingToken_ReturnsTrue() {
        repository.save(new DeviceToken(123L, "existing-token", Platform.ANDROID));

        assertThat(repository.existsByFcmToken("existing-token")).isTrue();
        assertThat(repository.existsByFcmToken("missing-token")).isFalse();
    }
}
```

- [ ] **Step 2: Start Docker (required for this test)**

```bash
docker-compose up -d
```

Expected: `vitalforge-notifications-db` container is running.

- [ ] **Step 3: Run test — expect failure (class not found)**

```bash
./mvnw test -Dtest=DeviceTokenRepositoryTest 2>&1 | tail -20
```

Expected: compilation error — `DeviceTokenRepository` does not exist yet.

- [ ] **Step 4: Create `DeviceTokenRepository.java`**

```java
package com.vitalforge.notification.repository;

import com.vitalforge.notification.model.DeviceToken;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface DeviceTokenRepository extends JpaRepository<DeviceToken, Long> {
    Optional<DeviceToken> findByUserId(Long userId);
    Optional<DeviceToken> findByFcmToken(String fcmToken);
    boolean existsByFcmToken(String fcmToken);
    void deleteByUserId(Long userId);
}
```

- [ ] **Step 5: Create `NotificationRepository.java`**

```java
package com.vitalforge.notification.repository;

import com.vitalforge.notification.model.Notification;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface NotificationRepository extends JpaRepository<Notification, Long> {
    Page<Notification> findByUserId(Long userId, Pageable pageable);
}
```

- [ ] **Step 6: Run test — expect pass**

```bash
./mvnw test -Dtest=DeviceTokenRepositoryTest
```

Expected: `Tests run: 3, Failures: 0, Errors: 0`

- [ ] **Step 7: Commit**

```bash
git add src/main/java/com/vitalforge/notification/repository/ \
        src/test/java/com/vitalforge/notification/repository/
git commit -m "feat: add DeviceToken and Notification repositories with tests"
```

---

## Chunk 2: Core Services

> Add DTOs, exception handling, security filter, Firebase config, and the core NotificationService and FcmService business logic.

---

### Task 7: DTOs and exceptions

**Files:**
- Create: `src/main/java/com/vitalforge/notification/dto/WorkoutEvent.java`
- Create: `src/main/java/com/vitalforge/notification/dto/RegisterTokenRequest.java`
- Create: `src/main/java/com/vitalforge/notification/dto/UnregisterTokenRequest.java`
- Create: `src/main/java/com/vitalforge/notification/dto/DeviceTokenResponse.java`
- Create: `src/main/java/com/vitalforge/notification/dto/NotificationResponse.java`
- Create: `src/main/java/com/vitalforge/notification/exception/DomainException.java`
- Create: `src/main/java/com/vitalforge/notification/exception/DeviceTokenNotFoundException.java`
- Create: `src/main/java/com/vitalforge/notification/exception/NotificationNotFoundException.java`
- Create: `src/main/java/com/vitalforge/notification/exception/GlobalExceptionHandler.java`

- [ ] **Step 1: Create DTOs**

`src/main/java/com/vitalforge/notification/dto/WorkoutEvent.java`:
```java
package com.vitalforge.notification.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public record WorkoutEvent(
    @JsonProperty("event_type")  String eventType,
    @JsonProperty("user_id")     Long userId,
    @JsonProperty("workout_id")  Long workoutId,
    @JsonProperty("total_sets")  Integer totalSets,
    @JsonProperty("total_volume") Double totalVolume,
    @JsonProperty("duration_minutes") Integer durationMinutes,
    @JsonProperty("streak_days") Integer streakDays,
    @JsonProperty("occurred_at") String occurredAt
) {}
```

`src/main/java/com/vitalforge/notification/dto/RegisterTokenRequest.java`:
```java
package com.vitalforge.notification.dto;

import com.vitalforge.notification.model.Platform;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record RegisterTokenRequest(
    @NotNull(message = "userId is required")   Long userId,
    @NotBlank(message = "fcmToken is required") String fcmToken,
    @NotNull(message = "platform is required")  Platform platform
) {}
```

`src/main/java/com/vitalforge/notification/dto/UnregisterTokenRequest.java`:
```java
package com.vitalforge.notification.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record UnregisterTokenRequest(
    @NotNull  Long userId,
    @NotBlank String fcmToken
) {}
```

`src/main/java/com/vitalforge/notification/dto/NotificationResponse.java`:
```java
package com.vitalforge.notification.dto;

import com.vitalforge.notification.model.Notification;

import java.time.LocalDateTime;

public record NotificationResponse(
    Long id,
    String eventType,
    String title,
    String body,
    String status,
    LocalDateTime sentAt,
    LocalDateTime readAt,
    LocalDateTime createdAt
) {
    public static NotificationResponse from(Notification n) {
        return new NotificationResponse(
            n.getId(), n.getEventType(), n.getTitle(), n.getBody(),
            n.getStatus().name(), n.getSentAt(), n.getReadAt(), n.getCreatedAt()
        );
    }
}
```

- [ ] **Step 2: Create exception hierarchy**

`src/main/java/com/vitalforge/notification/exception/DomainException.java`:
```java
package com.vitalforge.notification.exception;

import org.springframework.http.HttpStatus;

public abstract class DomainException extends RuntimeException {
    public DomainException(String message) { super(message); }
    public abstract HttpStatus getHttpStatus();
    public abstract String getErrorCode();
}
```

`src/main/java/com/vitalforge/notification/dto/DeviceTokenResponse.java`:
```java
package com.vitalforge.notification.dto;

import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Platform;

import java.time.LocalDateTime;

public record DeviceTokenResponse(
    Long id,
    Long userId,
    Platform platform,
    LocalDateTime createdAt
) {
    public static DeviceTokenResponse from(DeviceToken t) {
        return new DeviceTokenResponse(t.getId(), t.getUserId(), t.getPlatform(), t.getCreatedAt());
    }
}
```

`src/main/java/com/vitalforge/notification/exception/DeviceTokenNotFoundException.java`:
```java
package com.vitalforge.notification.exception;

import org.springframework.http.HttpStatus;

public class DeviceTokenNotFoundException extends DomainException {
    public DeviceTokenNotFoundException(Long userId) {
        super("No device token found for userId: " + userId);
    }
    @Override public HttpStatus getHttpStatus() { return HttpStatus.NOT_FOUND; }
    @Override public String getErrorCode() { return "DEVICE_TOKEN_NOT_FOUND"; }
}
```

`src/main/java/com/vitalforge/notification/exception/NotificationNotFoundException.java`:
```java
package com.vitalforge.notification.exception;

import org.springframework.http.HttpStatus;

public class NotificationNotFoundException extends DomainException {
    public NotificationNotFoundException(Long id) {
        super("Notification not found: id=" + id);
    }
    @Override public HttpStatus getHttpStatus() { return HttpStatus.NOT_FOUND; }
    @Override public String getErrorCode() { return "NOTIFICATION_NOT_FOUND"; }
}
```

- [ ] **Step 3: Create `GlobalExceptionHandler.java`**

```java
package com.vitalforge.notification.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.stream.Collectors;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(DomainException.class)
    public ResponseEntity<Map<String, Object>> handleDomain(DomainException ex) {
        log.warn("Domain exception: {}", ex.getErrorCode());
        return ResponseEntity.status(ex.getHttpStatus()).body(Map.of(
            "error", ex.getErrorCode(),
            "message", ex.getMessage(),
            "timestamp", LocalDateTime.now().toString()
        ));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> handleValidation(MethodArgumentNotValidException ex) {
        Map<String, String> errors = ex.getBindingResult().getFieldErrors().stream()
            .collect(Collectors.toMap(f -> f.getField(), f -> f.getDefaultMessage()));
        return ResponseEntity.badRequest().body(Map.of(
            "error", "VALIDATION_ERROR",
            "fields", errors,
            "timestamp", LocalDateTime.now().toString()
        ));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleUnexpected(Exception ex) {
        log.error("Unexpected error", ex);
        return ResponseEntity.internalServerError().body(Map.of(
            "error", "INTERNAL_ERROR",
            "message", "An unexpected error occurred",
            "timestamp", LocalDateTime.now().toString()
        ));
    }
}
```

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/vitalforge/notification/dto/ \
        src/main/java/com/vitalforge/notification/exception/
git commit -m "feat: add record DTOs, domain exception hierarchy, and global exception handler"
```

---

### Task 8: API key security filter

> **Fix applied — Spring Security removed.**
> `spring-boot-starter-security` was in the original plan solely to register `ApiKeyFilter`.
> A `@Component` that extends `OncePerRequestFilter` is auto-registered by Spring Boot without
> any security dependency. Removing it eliminates ~4MB of transitive dependencies, removes
> the Spring Security autoconfiguration (default login page, session management, CSRF handling),
> and eliminates a class of subtle configuration bugs.
>
> **Upside:** Simpler classpath, fewer surprises, same behaviour.
> **Tradeoff:** If you add OAuth2/JWT in V2, you'll add spring-security then — but that's the
> right time to add it, not before you need it.

**Files:**
- Create: `src/main/java/com/vitalforge/notification/config/ApiKeyFilter.java`
- ~~Create: `src/main/java/com/vitalforge/notification/config/SecurityConfig.java`~~ — **removed, not needed**

- [ ] **Step 1: Create `ApiKeyFilter.java`**

```java
package com.vitalforge.notification.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Component
@Slf4j
public class ApiKeyFilter extends OncePerRequestFilter {

    private final String validApiKey;

    public ApiKeyFilter(@Value("${app.api-key}") String validApiKey) {
        this.validApiKey = validApiKey;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain)
            throws ServletException, IOException {

        String path = request.getRequestURI();

        // Skip auth for health check
        if (path.startsWith("/actuator")) {
            filterChain.doFilter(request, response);
            return;
        }

        String apiKey = request.getHeader("X-API-Key");
        if (apiKey == null || !apiKey.equals(validApiKey)) {
            log.warn("Unauthorized request to {}: invalid or missing X-API-Key", path);
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.getWriter().write("{\"error\":\"UNAUTHORIZED\"}");
            return;
        }

        filterChain.doFilter(request, response);
    }
}
```

- [ ] **Step 2: Verify filter works**

```bash
docker-compose up -d
./mvnw spring-boot:run -Dspring-boot.run.profiles=local &

# Should return 401
curl -i http://localhost:8080/api/v1/notifications/1

# Should return 200
curl -i -H "X-API-Key: local-dev-api-key" http://localhost:8080/actuator/health
```

Stop app with `kill %1`.

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/vitalforge/notification/config/ pom.xml
git commit -m "feat: add API key security filter — X-API-Key header required on all endpoints"
```

---

### Task 9: Firebase config and FcmService

**Files:**
- Create: `src/main/java/com/vitalforge/notification/config/FirebaseConfig.java`
- Create: `src/main/java/com/vitalforge/notification/service/FcmService.java`
- Test: `src/test/java/com/vitalforge/notification/service/FcmServiceTest.java`

- [ ] **Step 1: Write failing FcmService test**

```java
package com.vitalforge.notification.service;

import com.google.firebase.messaging.FirebaseMessaging;
import com.vitalforge.notification.model.Notification;
import com.vitalforge.notification.model.NotificationStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FcmServiceTest {

    @Mock
    private FirebaseMessaging firebaseMessaging;

    @InjectMocks
    private FcmService fcmService;

    @Test
    void send_ValidTokenAndNotification_ReturnsFcmMessageId() throws Exception {
        when(firebaseMessaging.send(any())).thenReturn("projects/test/messages/123");

        Notification notification = new Notification(1L, "WORKOUT_LOGGED", "Great workout!", "You did 12 sets.");
        String messageId = fcmService.send("valid-fcm-token", notification);

        assertThat(messageId).isEqualTo("projects/test/messages/123");
    }

    @Test
    void send_FirebaseThrows_ReturnsNull() throws Exception {
        when(firebaseMessaging.send(any())).thenThrow(new RuntimeException("FCM error"));

        Notification notification = new Notification(1L, "WORKOUT_LOGGED", "title", "body");
        String messageId = fcmService.send("bad-token", notification);

        assertThat(messageId).isNull();
    }
}
```

- [ ] **Step 2: Run test — expect failure**

```bash
./mvnw test -Dtest=FcmServiceTest 2>&1 | tail -10
```

Expected: `FcmService` class not found.

- [ ] **Step 3: Create `FirebaseConfig.java`**

> **Fix applied — safe local-dev fallback via `fcm.enabled` flag.**
> The original config called `FirebaseMessaging.getInstance()` when credentials were absent,
> which throws `IllegalStateException` (no FirebaseApp initialized) and crashes startup locally.
> The fix uses a boolean flag so the bean is always created but FCM calls are skipped when disabled.
>
> **Upside:** Service starts cleanly locally with no credentials; the Kafka consumer path is
> fully testable end-to-end without Firebase. FAILED status in the notifications table is
> expected and correct for local dev.
>
> **Tradeoff:** A misconfigured production deploy (missing credentials but `fcm.enabled=true`)
> will start up and silently fail every FCM call rather than failing fast at boot.
> Mitigate with a startup health check or a `@PostConstruct` validation in prod profile.

Add to `application-local.yml`:
```yaml
fcm:
  enabled: false
```

`application.yml` default (production) — add:
```yaml
fcm:
  enabled: true
```

```java
package com.vitalforge.notification.config;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.messaging.FirebaseMessaging;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.ByteArrayInputStream;
import java.util.Base64;

@Configuration
@Slf4j
public class FirebaseConfig {

    @Value("${FIREBASE_CREDENTIALS_JSON:}")
    private String firebaseCredentialsJson;

    @Bean
    public FirebaseMessaging firebaseMessaging() throws Exception {
        if (firebaseCredentialsJson.isBlank()) {
            log.warn("FIREBASE_CREDENTIALS_JSON not set — initializing Firebase in degraded mode");
            if (FirebaseApp.getApps().isEmpty()) {
                FirebaseApp.initializeApp(FirebaseOptions.builder()
                    .setCredentials(new com.google.auth.oauth2.AnonymousCredentials())
                    .build());
            }
            return FirebaseMessaging.getInstance();
        }

        byte[] decoded = Base64.getDecoder().decode(firebaseCredentialsJson);
        GoogleCredentials credentials = GoogleCredentials.fromStream(
            new ByteArrayInputStream(decoded));

        if (FirebaseApp.getApps().isEmpty()) {
            FirebaseApp.initializeApp(FirebaseOptions.builder()
                .setCredentials(credentials)
                .build());
        }

        return FirebaseMessaging.getInstance();
    }
}
```

- [ ] **Step 4: Create `FcmService.java`**

```java
package com.vitalforge.notification.service;

import com.google.firebase.messaging.FirebaseMessaging;
import com.google.firebase.messaging.Message;
import com.vitalforge.notification.model.Notification;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class FcmService {

    private final FirebaseMessaging firebaseMessaging;
    private final boolean fcmEnabled;

    public FcmService(FirebaseMessaging firebaseMessaging,
                      @Value("${fcm.enabled:true}") boolean fcmEnabled) {
        this.firebaseMessaging = firebaseMessaging;
        this.fcmEnabled = fcmEnabled;
    }

    public String send(String fcmToken, Notification notification) {
        if (!fcmEnabled) {
            log.debug("FCM disabled — skipping send for notificationId={}", notification.getId());
            return null;
        }
        try {
            Message message = Message.builder()
                .setToken(fcmToken)
                .setNotification(com.google.firebase.messaging.Notification.builder()
                    .setTitle(notification.getTitle())
                    .setBody(notification.getBody())
                    .build())
                .putData("event_type", notification.getEventType())
                .putData("notification_id", String.valueOf(notification.getId()))
                .build();

            String messageId = firebaseMessaging.send(message);
            log.info("FCM sent: notificationId={}, messageId={}", notification.getId(), messageId);
            return messageId;

        } catch (Exception e) {
            log.error("FCM delivery failed: notificationId={}, error={}",
                notification.getId(), e.getMessage(), e);
            return null;
        }
    }
}
```

- [ ] **Step 5: Run test — expect pass**

```bash
./mvnw test -Dtest=FcmServiceTest
```

Expected: `Tests run: 2, Failures: 0, Errors: 0`

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/vitalforge/notification/config/FirebaseConfig.java \
        src/main/java/com/vitalforge/notification/service/FcmService.java \
        src/test/java/com/vitalforge/notification/service/FcmServiceTest.java
git commit -m "feat: add Firebase config and FcmService with tests"
```

---

### Task 10: NotificationService

**Files:**
- Create: `src/main/java/com/vitalforge/notification/service/NotificationService.java`
- Test: `src/test/java/com/vitalforge/notification/service/NotificationServiceTest.java`

- [ ] **Step 1: Write failing NotificationService tests**

```java
package com.vitalforge.notification.service;

import com.vitalforge.notification.dto.RegisterTokenRequest;
import com.vitalforge.notification.dto.WorkoutEvent;
import com.vitalforge.notification.model.*;
import com.vitalforge.notification.repository.DeviceTokenRepository;
import com.vitalforge.notification.repository.NotificationRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class NotificationServiceTest {

    @Mock DeviceTokenRepository deviceTokenRepository;
    @Mock NotificationRepository notificationRepository;
    @Mock FcmService fcmService;

    @InjectMocks
    NotificationService notificationService;

    @Test
    void handleWorkoutLogged_HasDeviceToken_SendsNotification() {
        DeviceToken token = new DeviceToken(1L, "fcm-token-123", Platform.IOS);
        when(deviceTokenRepository.findByUserId(1L)).thenReturn(Optional.of(token));
        when(notificationRepository.save(any())).thenAnswer(i -> i.getArgument(0));
        when(fcmService.send(eq("fcm-token-123"), any())).thenReturn("msg-id-456");

        WorkoutEvent event = new WorkoutEvent("WORKOUT_LOGGED", 1L, 10L, 12, 2400.0, 45, null, "2026-04-07T10:00:00Z");
        notificationService.handleEvent(event);

        verify(fcmService).send(eq("fcm-token-123"), any());
        verify(notificationRepository, times(2)).save(any()); // once PENDING, once SENT
    }

    @Test
    void handleWorkoutLogged_NoDeviceToken_SkipsWithoutError() {
        when(deviceTokenRepository.findByUserId(1L)).thenReturn(Optional.empty());

        WorkoutEvent event = new WorkoutEvent("WORKOUT_LOGGED", 1L, 10L, 12, 2400.0, 45, null, "2026-04-07T10:00:00Z");
        notificationService.handleEvent(event);

        verify(fcmService, never()).send(any(), any());
    }

    @Test
    void registerToken_NewToken_SavesDeviceToken() {
        when(deviceTokenRepository.findByUserId(1L)).thenReturn(Optional.empty());
        when(deviceTokenRepository.save(any())).thenAnswer(i -> i.getArgument(0));

        RegisterTokenRequest request = new RegisterTokenRequest(1L, "new-fcm-token", Platform.ANDROID);
        notificationService.registerToken(request);

        verify(deviceTokenRepository).save(any(DeviceToken.class));
    }

    @Test
    void registerToken_ExistingToken_UpdatesInPlace() {
        DeviceToken existing = new DeviceToken(1L, "old-token", Platform.IOS);
        when(deviceTokenRepository.findByUserId(1L)).thenReturn(Optional.of(existing));
        when(deviceTokenRepository.save(any())).thenAnswer(i -> i.getArgument(0));

        RegisterTokenRequest request = new RegisterTokenRequest(1L, "new-token", Platform.IOS);
        notificationService.registerToken(request);

        assertThat(existing.getFcmToken()).isEqualTo("new-token");
        verify(deviceTokenRepository).save(existing);
    }

    @Test
    void getNotifications_ReturnsPagedResults() {
        Notification n = new Notification(1L, "WORKOUT_LOGGED", "title", "body");
        Page<Notification> page = new PageImpl<>(List.of(n));
        when(notificationRepository.findByUserId(eq(1L), any())).thenReturn(page);

        var result = notificationService.getNotifications(1L, PageRequest.of(0, 20));

        assertThat(result.getContent()).hasSize(1);
    }
}
```

- [ ] **Step 2: Run tests — expect failure**

```bash
./mvnw test -Dtest=NotificationServiceTest 2>&1 | tail -10
```

Expected: `NotificationService` class not found.

- [ ] **Step 3: Create `NotificationService.java`**

```java
package com.vitalforge.notification.service;

import com.vitalforge.notification.dto.RegisterTokenRequest;
import com.vitalforge.notification.dto.UnregisterTokenRequest;
import com.vitalforge.notification.dto.WorkoutEvent;
import com.vitalforge.notification.exception.DeviceTokenNotFoundException;
import com.vitalforge.notification.model.*;
import com.vitalforge.notification.repository.DeviceTokenRepository;
import com.vitalforge.notification.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final DeviceTokenRepository deviceTokenRepository;
    private final NotificationRepository notificationRepository;
    private final FcmService fcmService;

    @Transactional
    public void handleEvent(WorkoutEvent event) {
        log.info("Handling event: type={}, userId={}", event.eventType(), event.userId());

        Optional<DeviceToken> tokenOpt = deviceTokenRepository.findByUserId(event.userId());
        if (tokenOpt.isEmpty()) {
            log.warn("No device token for userId={}, skipping notification", event.userId());
            return;
        }

        String title = buildTitle(event);
        String body = buildBody(event);

        Notification notification = new Notification(event.userId(), event.eventType(), title, body);
        notificationRepository.save(notification);

        String messageId = fcmService.send(tokenOpt.get().getFcmToken(), notification);

        if (messageId != null) {
            notification.markSent(messageId);
        } else {
            notification.markFailed();
        }
        notificationRepository.save(notification);
    }

    @Transactional
    public DeviceToken registerToken(RegisterTokenRequest request) {
        Optional<DeviceToken> existing = deviceTokenRepository.findByUserId(request.userId());

        DeviceToken token = existing.orElse(new DeviceToken(request.userId(), request.fcmToken(), request.platform()));
        if (existing.isPresent()) {
            token.updateToken(request.fcmToken(), request.platform());
        }

        return deviceTokenRepository.save(token);
    }

    @Transactional
    public void unregisterToken(UnregisterTokenRequest request) {
        deviceTokenRepository.findByFcmToken(request.fcmToken())
            .ifPresent(deviceTokenRepository::delete);
    }

    @Transactional(readOnly = true)
    public Page<Notification> getNotifications(Long userId, Pageable pageable) {
        return notificationRepository.findByUserId(userId, pageable);
    }

    @Transactional
    public Notification markRead(Long notificationId) {
        Notification notification = notificationRepository.findById(notificationId)
            .orElseThrow(() -> new NotificationNotFoundException(notificationId));
        notification.markRead();
        return notificationRepository.save(notification);
    }

    private String buildTitle(WorkoutEvent event) {
        return switch (event.eventType()) {
            case "WORKOUT_LOGGED"  -> "Great workout! 💪";
            case "STREAK_REACHED"  -> "You're on a streak! 🔥";
            case "GOAL_ACHIEVED"   -> "Goal achieved! 🎉";
            default                -> "VitalForge";
        };
    }

    private String buildBody(WorkoutEvent event) {
        return switch (event.eventType()) {
            case "WORKOUT_LOGGED" -> String.format(
                "You logged %d sets and %.0f lbs of volume today.", event.totalSets(), event.totalVolume());
            case "STREAK_REACHED" -> String.format(
                "%d days in a row — keep it up!", event.streakDays());
            case "GOAL_ACHIEVED"  -> "You crushed it. Check your progress!";
            default               -> "You have a new update.";
        };
    }
}
```

- [ ] **Step 4: Run tests — expect pass**

```bash
./mvnw test -Dtest=NotificationServiceTest
```

Expected: `Tests run: 5, Failures: 0, Errors: 0`

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/vitalforge/notification/service/NotificationService.java \
        src/test/java/com/vitalforge/notification/service/NotificationServiceTest.java
git commit -m "feat: add NotificationService with event handling, token management, and TDD tests"
```

---

## Chunk 3: HTTP Layer and Kafka Consumer

> Wire up the REST controller, Kafka config, and the event consumer. End-to-end flow complete after this chunk.

---

### Task 11: Kafka config and consumer

> **Fix applied — Dead Letter Topic (DLT) added via Spring Kafka's `DefaultErrorHandler`.**
> The original consumer caught all exceptions and silently dropped them (no acknowledgment),
> meaning a malformed message would be redelivered indefinitely, blocking that partition for all
> subsequent messages — a classic poison pill scenario.
>
> **Upside:** After 3 retry attempts (with 1s backoff), unprocessable messages are forwarded to
> `vitalforge.workout.events.DLT` and the original offset is committed. The main topic keeps
> flowing. DLT messages can be inspected, replayed, or alerting can be added later.
>
> **Tradeoff:** You now need to monitor the DLT. An unconsumed DLT silently accumulates bad
> messages — add a log/metric on DLT consumption in a follow-up. Also: the consumer method
> now lets exceptions propagate (instead of catching them) so the error handler can intercept
> them. This means your consumer logs will show Spring Kafka retry noise on failures — expected.

**Files:**
- Create: `src/main/java/com/vitalforge/notification/config/KafkaConfig.java`
- Create: `src/main/java/com/vitalforge/notification/consumer/WorkoutEventConsumer.java`
- Test: `src/test/java/com/vitalforge/notification/consumer/WorkoutEventConsumerTest.java`

- [ ] **Step 1: Write failing consumer test**

```java
package com.vitalforge.notification.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vitalforge.notification.dto.WorkoutEvent;
import com.vitalforge.notification.service.NotificationService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WorkoutEventConsumerTest {

    @Mock NotificationService notificationService;
    @Mock Acknowledgment acknowledgment;
    @Mock ObjectMapper objectMapper;

    @InjectMocks
    WorkoutEventConsumer consumer;

    @Test
    void consume_ValidMessage_ProcessesAndAcknowledges() throws Exception {
        String message = """
            {"event_type":"WORKOUT_LOGGED","user_id":1,"workout_id":10,
             "total_sets":12,"total_volume":2400.0,"duration_minutes":45,
             "occurred_at":"2026-04-07T10:00:00Z"}
            """;
        WorkoutEvent event = new WorkoutEvent("WORKOUT_LOGGED", 1L, 10L, 12, 2400.0, 45, null, "2026-04-07T10:00:00Z");
        when(objectMapper.readValue(message, WorkoutEvent.class)).thenReturn(event);

        consumer.consume(message, acknowledgment);

        verify(notificationService).handleEvent(event);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void consume_ServiceThrows_DoesNotAcknowledge() throws Exception {
        String message = "{\"event_type\":\"WORKOUT_LOGGED\",\"user_id\":1}";
        WorkoutEvent event = new WorkoutEvent("WORKOUT_LOGGED", 1L, null, null, null, null, null, null);
        when(objectMapper.readValue(message, WorkoutEvent.class)).thenReturn(event);
        doThrow(new RuntimeException("DB error")).when(notificationService).handleEvent(any());

        consumer.consume(message, acknowledgment);

        verify(acknowledgment, never()).acknowledge();
    }
}
```

- [ ] **Step 2: Run test — expect failure**

```bash
./mvnw test -Dtest=WorkoutEventConsumerTest 2>&1 | tail -10
```

- [ ] **Step 3: Create `KafkaConfig.java`**

```java
package com.vitalforge.notification.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG, groupId,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10
        ));
    }

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class
        ));
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        // After 3 retries (1s apart), publish to DLT and commit the original offset
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
            kafkaTemplate,
            (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition())
        );
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
```

- [ ] **Step 4: Create `WorkoutEventConsumer.java`**

```java
package com.vitalforge.notification.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vitalforge.notification.dto.WorkoutEvent;
import com.vitalforge.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class WorkoutEventConsumer {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "vitalforge.workout.events", groupId = "notification-service")
    public void consume(String message, Acknowledgment acknowledgment) throws Exception {
        WorkoutEvent event = objectMapper.readValue(message, WorkoutEvent.class);
        log.info("Consumed event: type={}, userId={}", event.eventType(), event.userId());
        notificationService.handleEvent(event);
        acknowledgment.acknowledge();
        // Exceptions propagate to DefaultErrorHandler — retried 3x then sent to DLT
    }
}
```

- [ ] **Step 5: Run test — expect pass**

```bash
./mvnw test -Dtest=WorkoutEventConsumerTest
```

Expected: `Tests run: 2, Failures: 0, Errors: 0`

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/vitalforge/notification/config/KafkaConfig.java \
        src/main/java/com/vitalforge/notification/consumer/ \
        src/test/java/com/vitalforge/notification/consumer/
git commit -m "feat: add Kafka consumer with manual ack and KafkaConfig with concurrency=3"
```

---

### Task 12: REST controller

**Files:**
- Create: `src/main/java/com/vitalforge/notification/controller/NotificationController.java`
- Test: `src/test/java/com/vitalforge/notification/controller/NotificationControllerTest.java`

- [ ] **Step 1: Write failing controller tests**

```java
package com.vitalforge.notification.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vitalforge.notification.dto.RegisterTokenRequest;
import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Notification;
import com.vitalforge.notification.model.Platform;
import com.vitalforge.notification.service.NotificationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.PageImpl;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(NotificationController.class)
@ActiveProfiles("test")
class NotificationControllerTest {

    @Autowired MockMvc mockMvc;
    @Autowired ObjectMapper objectMapper;
    @MockBean NotificationService notificationService;

    @Test
    void registerToken_ValidRequest_Returns200() throws Exception {
        DeviceToken token = new DeviceToken(1L, "fcm-token", Platform.IOS);
        when(notificationService.registerToken(any())).thenReturn(token);

        RegisterTokenRequest request = new RegisterTokenRequest(1L, "fcm-token", Platform.IOS);

        mockMvc.perform(post("/api/v1/devices/token")
                .header("X-API-Key", "test-api-key")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.userId").value(1));
    }

    @Test
    void getNotifications_ValidUser_ReturnsPage() throws Exception {
        Notification n = new Notification(1L, "WORKOUT_LOGGED", "Great workout!", "12 sets.");
        when(notificationService.getNotifications(eq(1L), any()))
            .thenReturn(new PageImpl<>(List.of(n)));

        mockMvc.perform(get("/api/v1/notifications/1")
                .header("X-API-Key", "test-api-key"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.content[0].eventType").value("WORKOUT_LOGGED"));
    }

    @Test
    void registerToken_MissingApiKey_Returns401() throws Exception {
        mockMvc.perform(post("/api/v1/devices/token")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{}"))
            .andExpect(status().isUnauthorized());
    }
}
```

- [ ] **Step 2: Run tests — expect failure**

```bash
./mvnw test -Dtest=NotificationControllerTest 2>&1 | tail -10
```

- [ ] **Step 3: Create `NotificationController.java`**

```java
package com.vitalforge.notification.controller;

import com.vitalforge.notification.dto.*;
import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Notification;
import com.vitalforge.notification.service.NotificationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.data.domain.Pageable;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationService notificationService;

    @PostMapping("/devices/token")
    public ResponseEntity<DeviceTokenResponse> registerToken(
            @Valid @RequestBody RegisterTokenRequest request) {
        return ResponseEntity.ok(DeviceTokenResponse.from(notificationService.registerToken(request)));
    }

    @DeleteMapping("/devices/token")
    public ResponseEntity<Void> unregisterToken(
            @Valid @RequestBody UnregisterTokenRequest request) {
        notificationService.unregisterToken(request);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/notifications/{userId}")
    public ResponseEntity<Page<NotificationResponse>> getNotifications(
            @PathVariable Long userId,
            @PageableDefault(size = 20, sort = "createdAt",
                             direction = Sort.Direction.DESC) Pageable pageable) {
        return ResponseEntity.ok(
            notificationService.getNotifications(userId, pageable)
                               .map(NotificationResponse::from));
    }

    @PatchMapping("/notifications/{id}/read")
    public ResponseEntity<NotificationResponse> markRead(@PathVariable Long id) {
        return ResponseEntity.ok(
            NotificationResponse.from(notificationService.markRead(id)));
    }
}
```

- [ ] **Step 4: Run tests — expect pass**

```bash
./mvnw test -Dtest=NotificationControllerTest
```

Expected: `Tests run: 3, Failures: 0, Errors: 0`

- [ ] **Step 5: Run all tests**

```bash
./mvnw test
```

Expected: all tests pass, 0 failures.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/vitalforge/notification/controller/ \
        src/test/java/com/vitalforge/notification/controller/
git commit -m "feat: add REST controller with device token and notification endpoints"
```

---

### Task 13: Integration test (end-to-end)

**Files:**
- Test: `src/test/java/com/vitalforge/notification/integration/NotificationIntegrationTest.java`

- [ ] **Step 1: Add `awaitility` to `pom.xml`**

```xml
<dependency>
    <groupId>org.awaitility</groupId>
    <artifactId>awaitility</artifactId>
    <version>4.2.1</version>
    <scope>test</scope>
</dependency>
```

Run `./mvnw dependency:resolve -q` to confirm it downloads.

- [ ] **Step 2: Write integration test**

```java
package com.vitalforge.notification.integration;

import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Platform;
import com.vitalforge.notification.repository.DeviceTokenRepository;
import com.vitalforge.notification.repository.NotificationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"vitalforge.workout.events"})
@Testcontainers
@ActiveProfiles("test")
@DirtiesContext
@ContextConfiguration(initializers = NotificationIntegrationTest.Initializer.class)
class NotificationIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
        .withDatabaseName("vitalforge_notifications")
        .withUsername("postgres")
        .withPassword("postgres");

    static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        public void initialize(ConfigurableApplicationContext ctx) {
            TestPropertyValues.of(
                "DATABASE_URL=" + postgres.getJdbcUrl(),
                "DATABASE_USERNAME=" + postgres.getUsername(),
                "DATABASE_PASSWORD=" + postgres.getPassword()
            ).applyTo(ctx.getEnvironment());
        }
    }

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired NotificationRepository notificationRepository;
    @Autowired DeviceTokenRepository deviceTokenRepository;

    @BeforeEach
    void setUp() {
        notificationRepository.deleteAll();
        deviceTokenRepository.deleteAll();
        deviceTokenRepository.save(new DeviceToken(1L, "test-fcm-token", Platform.IOS));
    }

    @Test
    void workoutLoggedEvent_WithDeviceToken_CreatesNotificationRecord() {
        String event = """
            {"event_type":"WORKOUT_LOGGED","user_id":1,"workout_id":99,
             "total_sets":10,"total_volume":1500.0,"duration_minutes":30,
             "occurred_at":"2026-04-07T10:00:00Z"}
            """;

        kafkaTemplate.send("vitalforge.workout.events", event);

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            var notifications = notificationRepository.findAll();
            assertThat(notifications).hasSize(1);
            // FCM will be FAILED in tests (no Firebase credentials) — that is expected
            assertThat(notifications.get(0).getUserId()).isEqualTo(1L);
            assertThat(notifications.get(0).getEventType()).isEqualTo("WORKOUT_LOGGED");
        });
    }
}
```

- [ ] **Step 3: Run integration test**

```bash
./mvnw test -Dtest=NotificationIntegrationTest
```

Expected: `Tests run: 1, Failures: 0, Errors: 0`

- [ ] **Step 4: Run full test suite**

```bash
./mvnw test
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/test/java/com/vitalforge/notification/integration/ pom.xml
git commit -m "test: add end-to-end integration test with EmbeddedKafka and Testcontainers"
```

---

## Chunk 4: Rails and Mobile Integration

> Add the Kafka producer to Rails and the device token registration to React Native.

---

### Task 14: Rails Kafka producer

**Files (vital-forge-v1 repo):**
- Create: `app/services/kafka_producer.rb`
- Modify: `app/controllers/api/v1/workouts_controller.rb`
- Modify: `Gemfile`

- [ ] **Step 1: Add rdkafka gem to Rails**

In `vital-forge-v1/Gemfile`, add:
```ruby
gem 'rdkafka', '~> 0.15'
```

Then:
```bash
cd vital-forge-v1
bundle install
```

- [ ] **Step 2: Create `kafka_producer.rb`**

> **Fix applied — singleton producer instance.**
> The original plan called `build_producer` on every `publish` invocation, creating a new
> TCP connection, metadata fetch, and librdkafka thread pool for every workout logged.
> The fix memoizes the producer at the class level with `@producer ||= build_producer`.
>
> **Upside:** One persistent connection per Puma worker process — vastly lower overhead,
> faster publishes, fewer open sockets.
> **Tradeoff:** If the broker connection drops, `@producer` holds a stale handle. The
> `rescue` block resets it to `nil` so the next call gets a fresh producer — this is the
> correct recovery pattern. In multi-process Rails (Puma workers), each OS process gets
> its own `@producer` which is what you want — librdkafka producers must not be shared
> across `fork()` boundaries.

```ruby
# app/services/kafka_producer.rb
class KafkaProducer
  TOPIC = "vitalforge.workout.events"

  class << self
    def publish(payload)
      return unless kafka_configured?

      producer.produce(
        topic: TOPIC,
        payload: payload.to_json,
        key: payload[:user_id].to_s
      ).wait
      Rails.logger.info("Kafka: published #{payload[:event_type]} for user #{payload[:user_id]}")
    rescue StandardError => e
      Rails.logger.error("Kafka publish failed: #{e.message}")
      @producer = nil  # reset so next call reconnects
      # do not re-raise — notification failure must not break workout logging
    end

    private

    def producer
      @producer ||= build_producer
    end

    def kafka_configured?
      ENV["KAFKA_BOOTSTRAP_SERVERS"].present?
    end

    def build_producer
      config = { "bootstrap.servers": ENV["KAFKA_BOOTSTRAP_SERVERS"] }

      if ENV["KAFKA_API_KEY"].present?
        config.merge!(
          "security.protocol": "sasl_ssl",
          "sasl.mechanism": "PLAIN",
          "sasl.username": ENV["KAFKA_API_KEY"],
          "sasl.password": ENV["KAFKA_API_SECRET"],
          "acks": "all",
          "enable.idempotence": true
        )
      end

      Rdkafka::Config.new(config).producer
    end
  end
end
```

- [ ] **Step 3: Publish event after workout save**

In `vital-forge-v1/app/controllers/api/v1/workouts_controller.rb`, find the `create` action and add the Kafka publish call after `@workout` is successfully saved:

```ruby
def create
  @workout = current_user.workouts.build(workout_params)

  if @workout.save
    # Publish Kafka event — failure must not break the response
    KafkaProducer.publish({
      event_type: "WORKOUT_LOGGED",
      user_id: current_user.id,
      workout_id: @workout.id,
      workout_date: @workout.workout_date,
      total_sets: @workout.workout_exercises.sum { |we| we.exercise_sets.count },
      total_volume: @workout.workout_exercises.sum { |we|
        we.exercise_sets.sum { |s| (s.weight || 0) * (s.reps || 0) }
      },
      duration_minutes: @workout.duration_minutes,
      occurred_at: Time.current.iso8601
    })

    render json: @workout, status: :created
  else
    render json: { errors: @workout.errors }, status: :unprocessable_entity
  end
end
```

If the controller structure differs, place the `KafkaProducer.publish(...)` call immediately after `@workout.save` returns truthy, before the `render` call.

- [ ] **Step 4: Add Kafka env vars to Rails Railway service**

In Railway dashboard, add to the Rails service:
```
KAFKA_BOOTSTRAP_SERVERS=<from Confluent Cloud>
KAFKA_API_KEY=<from Confluent Cloud>
KAFKA_API_SECRET=<from Confluent Cloud>
```

- [ ] **Step 5: Write Rails unit test for producer**

```ruby
# spec/services/kafka_producer_spec.rb
RSpec.describe KafkaProducer do
  describe '.publish' do
    context 'when Kafka is not configured' do
      before { allow(ENV).to receive(:[]).with("KAFKA_BOOTSTRAP_SERVERS").and_return(nil) }

      it 'returns early without publishing' do
        expect(Rdkafka::Config).not_to receive(:new)
        KafkaProducer.publish({ event_type: "WORKOUT_LOGGED", user_id: 1 })
      end
    end
  end
end
```

- [ ] **Step 6: Commit (in vital-forge-v1)**

```bash
cd vital-forge-v1
git add app/services/kafka_producer.rb spec/services/kafka_producer_spec.rb Gemfile Gemfile.lock
git commit -m "feat: add KafkaProducer service to publish workout events"
```

---

### Task 15: React Native device token registration

**Files (vital-forge-mobile-v1 repo):**
- Modify: `app/_layout.tsx`
- Create: `src/services/notificationService.ts`

- [ ] **Step 1: Install Expo notifications library**

```bash
cd vital-forge-mobile-v1
npx expo install expo-notifications
```

- [ ] **Step 2: Create `notificationService.ts`**

```typescript
// src/services/notificationService.ts
import * as Notifications from 'expo-notifications';
import { Platform } from 'react-native';

const NOTIFICATION_SERVICE_URL = process.env.EXPO_PUBLIC_NOTIFICATION_SERVICE_URL;
const API_KEY = process.env.EXPO_PUBLIC_NOTIFICATION_API_KEY;

export async function registerForPushNotifications(userId: number): Promise<void> {
  const { status } = await Notifications.requestPermissionsAsync();
  if (status !== 'granted') {
    console.warn('Push notification permission denied');
    return;
  }

  const token = await Notifications.getDevicePushTokenAsync();

  await fetch(`${NOTIFICATION_SERVICE_URL}/api/v1/devices/token`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-API-Key': API_KEY ?? '',
    },
    body: JSON.stringify({
      userId,
      fcmToken: token.data,
      platform: Platform.OS === 'ios' ? 'IOS' : 'ANDROID',
    }),
  });
}
```

- [ ] **Step 3: Call registration after login**

In `vital-forge-mobile-v1/src/features/auth/authApi.ts`, find the `login` mutation's `onQueryStarted` or the component that handles login success. Add the call after the user ID is available.

If registration is handled in a component (e.g., `app/home.tsx` or `app/_layout.tsx`), add:

```typescript
import { registerForPushNotifications } from '@/src/services/notificationService';
import { useGetCurrentUserQuery } from '@/src/features/auth/authApi';
import { useEffect } from 'react';

// Inside the component that renders after auth:
const { data: currentUser } = useGetCurrentUserQuery();

useEffect(() => {
  if (currentUser?.id) {
    registerForPushNotifications(currentUser.id).catch(err =>
      console.warn('Push notification registration failed:', err)
    );
  }
}, [currentUser?.id]);
```

Place this in `app/home.tsx` (the protected dashboard) so it runs once after login. The `.catch()` ensures notification failure never crashes the app.

- [ ] **Step 4: Add env vars to mobile**

In `vital-forge-mobile-v1/.env`:
```bash
EXPO_PUBLIC_NOTIFICATION_SERVICE_URL=https://your-spring-boot.railway.app
EXPO_PUBLIC_NOTIFICATION_API_KEY=your-api-key
```

- [ ] **Step 5: Commit (in vital-forge-mobile-v1)**

```bash
cd vital-forge-mobile-v1
git add src/services/notificationService.ts app/_layout.tsx .env.example
git commit -m "feat: add push notification registration on login"
```

---

## Chunk 5: Deployment

> Deploy the Spring Boot service to Railway and verify the end-to-end flow.

---

### Task 16: Deploy to Railway and verify end-to-end

- [ ] **Step 1: Set up Confluent Cloud**

1. Sign up at `confluent.cloud`
2. Create a Basic cluster (free tier)
3. Create topic: `vitalforge.workout.events` — 3 partitions, 7-day retention
4. Create API key — copy bootstrap servers, API key, secret

- [ ] **Step 2: Set up Supabase**

1. Create new project at `supabase.com`: `vitalforge-notifications`
2. Settings → Database → Connection string → URI tab
3. Copy the **direct connection URL** (port **5432**, NOT 6543)
4. Note the password

- [ ] **Step 3: Set up Firebase**

1. `console.firebase.google.com` → New project: `vitalforge-notifications`
2. Project settings → Service accounts → Generate new private key → download JSON
3. Base64 encode: `cat firebase-service-account.json | base64 | pbcopy`
4. Delete the JSON file — never commit it

- [ ] **Step 4: Deploy to Railway**

1. Railway dashboard → New project → Deploy from GitHub
2. Select `vital-forge-notification-service-v1`
3. Set environment variables (Settings → Variables):

```
DATABASE_URL=jdbc:postgresql://db.<ref>.supabase.co:5432/postgres
DATABASE_USERNAME=postgres
DATABASE_PASSWORD=<supabase password>
KAFKA_BOOTSTRAP_SERVERS=<confluent bootstrap>
KAFKA_API_KEY=<confluent key>
KAFKA_API_SECRET=<confluent secret>
FIREBASE_CREDENTIALS_JSON=<base64 encoded JSON>
API_KEY=<generate: openssl rand -hex 32>
SPRING_PROFILES_ACTIVE=production
PORT=8080
```

- [ ] **Step 5: Verify deployment**

```bash
curl https://your-service.railway.app/actuator/health
```

Expected: `{"status":"UP"}`

- [ ] **Step 6: Verify end-to-end**

1. Register a device token via the mobile app (or curl):
```bash
curl -X POST https://your-service.railway.app/api/v1/devices/token \
  -H "X-API-Key: your-api-key" \
  -H "Content-Type: application/json" \
  -d '{"userId": 1, "fcmToken": "test-token", "platform": "IOS"}'
```

2. Log a workout in the Rails app — Kafka event publishes
3. Spring Boot consumer picks it up → FCM push delivers to phone
4. Verify notification appears in notification history:
```bash
curl https://your-service.railway.app/api/v1/notifications/1 \
  -H "X-API-Key: your-api-key"
```

- [ ] **Step 7: Final commit**

```bash
git tag v0.1.0
git push origin main --tags
```

---

## Summary

| Chunk | Tasks | Outcome |
|---|---|---|
| 1: Foundation | 1-6 | Scaffold, Docker, DB migrations, entities, repos |
| 2: Core Services | 7-10 | DTOs, exceptions, security, Firebase, NotificationService |
| 3: HTTP Layer | 11-13 | Kafka consumer, REST controller, integration test |
| 4: Integration | 14-15 | Rails producer, React Native token registration |
| 5: Deployment | 16 | Live on Railway, end-to-end verified |
