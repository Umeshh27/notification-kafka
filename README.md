# Event-Driven Notification System with Apache Kafka

An enterprise-grade, high-throughput, decoupled notification microservice system built using **Node.js (ES Modules)**, **Express**, **Apache Kafka**, and **MySQL**.

This system demonstrates core principles of Event-Driven Architecture (EDA), at-least-once message processing guarantees, manual Kafka offset management, and database-level idempotency to prevent duplicate notifications during network retries.

---

## 🏗️ System Architecture

The architecture consists of an API gateway (Producer), an event streaming broker (Kafka), a background worker (Consumer), and a relational storage layer (MySQL) orchestratable via Docker Compose.

```mermaid
graph TD
    %% Clients
    Client[HTTP Client / Frontend]

    %% Services
    subgraph API Layer [API Service - Port 3000]
        API[Express Gateway]
        Producer[Kafka Producer]
    end

    subgraph Broker [Event Streaming Broker]
        Zk[ZooKeeper]
        Kafka[Apache Kafka - Topic: user-activity]
    end

    subgraph Worker Layer [Consumer Service]
        Consumer[Kafka Consumer]
        Processor[Event Processor & Mapper]
    end

    subgraph Storage [Persistence Layer]
        MySQL[(MySQL 8.0 - Database: notification_db)]
    end

    %% Flow lines
    Client -->|1. POST /api/user-activity-events| API
    API -->|2. Validate & Envelope| Producer
    Producer -->|3. Publish Event acks=all| Kafka
    Kafka -->|4. Deliver Event| Consumer
    Consumer -->|5. Map event_type to message| Processor
    Processor -->|6. Idempotent Insert unique event_id| MySQL
    Consumer -->|7. Commit Offset| Kafka
    
    Client -->|8. GET /api/users/:userId/notifications| API
    API -->|9. Query Unread| MySQL
    Client -->|10. PATCH /api/notifications/:id/read| API
    API -->|11. Update status to 'read'| MySQL

    %% Links
    classDef service fill:#f9f,stroke:#333,stroke-width:2px;
    classDef storage fill:#8f8,stroke:#333,stroke-width:2px;
    classDef broker fill:#f96,stroke:#333,stroke-width:2px;
    class API,Consumer service;
    class MySQL storage;
    class Kafka broker;
```

---

## 📁 Repository Structure

```
notification-service/ (Root)
├── .env.example              # Template for environment configuration
├── .env                      # Local runtime environment secrets (ignored by Git)
├── docker-compose.yml        # Orchestration with healthcheck & dependency checks
├── README.md                 # System overview and operational playbook
├── database/
│   └── init.sql              # MySQL schema definition (mounted to container init)
├── api-service/
│   ├── src/
│   │   ├── app.js            # Express app server & startup configuration
│   │   ├── config.js         # Unified config parsing
│   │   ├── db.js             # MySQL Connection Pool
│   │   ├── kafka.js          # Kafka client & producer lifecycle helper
│   │   └── routes.js         # API Route definitions & input validators
│   ├── tests/
│   │   └── api.test.js       # Express endpoints & validator unit tests
│   ├── Dockerfile            # Lightweight Node production container build
│   └── package.json          # Node dependencies & test runners
└── consumer-service/
    ├── src/
    │   ├── index.js          # Consumer main entry
    │   ├── config.js         # Unified config parsing
    │   ├── db.js             # MySQL Connection Pool
    │   ├── kafka.js          # Consumer group connection & manual commit loop
    │   └── handler.js        # Business mapper & idempotency processor
    ├── tests/
    │   └── consumer.test.js  # Event mapper & DB retry exception unit tests
    ├── Dockerfile            # Lightweight Node production container build
    └── package.json          # Node dependencies & test runners
```

---

## ⚙️ Configuration & Environment

The application configuration resides in environment variables. A template is provided in [.env.example](file:///c:/Users/hp/Documents/notification-kafka/.env.example). Create your local environment configuration:

```bash
cp .env.example .env
```

### Config Variables

| Key | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | Port for the API service to listen on. |
| `DB_HOST` | `mysql` | Hostname of the MySQL server (use `localhost` outside Docker). |
| `DB_PORT` | `3306` | Port of the MySQL database inside Docker network. If connecting from the host machine (outside Docker), use port `3307` to avoid local conflicts. |
| `DB_USER` | `notification_user` | MySQL authorization username. |
| `DB_PASSWORD` | `notification_pass` | MySQL authorization password. |
| `DB_NAME` | `notification_db` | Name of the database schema. |
| `KAFKA_BROKERS` | `kafka:9092` | Comma-separated addresses of Kafka bootstrap brokers. |
| `KAFKA_CLIENT_ID` | `notification-service` | Kafka Client identifier. |
| `KAFKA_TOPIC` | `user-activity` | Kafka topic name where activity events are published. |
| `KAFKA_CONSUMER_GROUP` | `notification-consumer-group` | Kafka Consumer Group ID for offset tracking. |

---

## 🗄️ Database Schema & Idempotency

The schema is defined in [database/init.sql](file:///c:/Users/hp/Documents/notification-kafka/database/init.sql).

### Table Schema: `notifications`

```sql
CREATE TABLE IF NOT EXISTS notifications (
  notification_id VARCHAR(36) PRIMARY KEY,
  recipient_user_id VARCHAR(36) NOT NULL,
  event_type VARCHAR(100) NOT NULL,
  message_content TEXT NOT NULL,
  status ENUM('unread', 'read') NOT NULL DEFAULT 'unread',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  processed_event_id VARCHAR(36) NOT NULL,
  UNIQUE KEY unique_processed_event_id (processed_event_id)
);
```

### Idempotent Processing
- **Constraint**: A `UNIQUE` key is defined on `processed_event_id` (which maps to the Kafka message `event_id`).
- **Enforcement**: If Kafka delivers a message more than once (e.g., due to consumer crash-recovery before committing or networking glitches), the consumer service issues an insert. The database rejects it with an `ER_DUP_ENTRY` error.
- **Handling**: The consumer catches this error, logs `Skipped duplicate event message. Event ID: <id>` as information, and gracefully commits the offset to advance. It does not crash.

---

## 🔌 API Endpoints Specification

### 1. Publish Event
- **Endpoint**: `POST /api/user-activity-events`
- **Description**: Validates schema and publishes a structured activity event to Kafka.
- **Headers**: `Content-Type: application/json`
- **Request Body Examples**:

  *For likes (`user_liked_post`):*
  ```json
  {
    "event_type": "user_liked_post",
    "payload": {
      "user_id": "11111111-1111-1111-1111-111111111111",
      "post_id": "33333333-3333-3333-3333-333333333333",
      "liked_by_user_id": "22222222-2222-2222-2222-222222222222"
    }
  }
  ```

  *For comments (`user_commented`):*
  ```json
  {
    "event_type": "user_commented",
    "payload": {
      "user_id": "11111111-1111-1111-1111-111111111111",
      "post_id": "33333333-3333-3333-3333-333333333333",
      "commented_by_user_id": "22222222-2222-2222-2222-222222222222"
    }
  }
  ```

- **Validation Rules**:
  - `event_type` must be a non-empty string.
  - `payload` must be an object.
  - `payload.user_id` must be a valid UUID.
  - Specific fields for the event (`liked_by_user_id` / `commented_by_user_id`) must be valid UUIDs.
- **Response**: `202 Accepted`
  ```json
  {
    "message": "Event published successfully",
    "event_id": "8c6b7582-7d2d-419b-ab0a-ef025539ba96"
  }
  ```

### 2. Fetch Notifications
- **Endpoint**: `GET /api/users/{userId}/notifications`
- **Description**: Returns all unread notifications for a specific user, sorted from newest to oldest.
- **Validation Rules**: `{userId}` must be a valid UUID string.
- **Response**: `200 OK`
  ```json
  [
    {
      "notification_id": "76fd5cd4-8840-42cf-990e-436deec0f9df",
      "recipient_user_id": "11111111-1111-1111-1111-111111111111",
      "event_type": "user_liked_post",
      "message_content": "User 22222222-2222-2222-2222-222222222222 liked your post",
      "status": "unread",
      "created_at": "2026-06-27T05:44:22.000Z",
      "processed_event_id": "8c6b7582-7d2d-419b-ab0a-ef025539ba96"
    }
  ]
  ```

### 3. Mark Notification Read
- **Endpoint**: `PATCH /api/notifications/{notificationId}/read`
- **Description**: Marks a notification as read.
- **Validation Rules**: `{notificationId}` must be a valid UUID string.
- **Response Statuses**:
  - `204 No Content` - Success.
  - `404 Not Found` - Notification ID does not exist in the database.

---

## 📨 Kafka Message Schema

The message envelope published by the API to Kafka on the `user-activity` topic conforms to:

```json
{
  "event_id": "8c6b7582-7d2d-419b-ab0a-ef025539ba96",
  "timestamp": "2026-06-27T05:44:22.123Z",
  "source": "api-service",
  "event_type": "user_liked_post",
  "payload": {
    "user_id": "22222222-2222-2222-2222-222222222222", 
    "recipient_id": "11111111-1111-1111-1111-111111111111",
    "post_id": "33333333-3333-3333-3333-333333333333"
  }
}
```

- **Mapping details**: The actor is normalized into `payload.user_id` and the notification target is normalized into `payload.recipient_id`.

---

## 🛠️ Local Development & Testing

### 1. Pre-requisites
- Docker & Docker Compose
- Node.js 18+ (optional, only for running unit tests locally)

### 2. Running Unit Tests
Unit tests use Sinon for stubbing dependencies (Kafka client and MySQL pools), ensuring they run isolated from live brokers and databases.

Run API Service tests:
```bash
cd api-service
npm install
npm test
```

Run Consumer Service tests:
```bash
cd ../consumer-service
npm install
npm test
```

### 3. Start the entire Docker Compose Stack
Boot the database initialization, message broker cluster, API, and consumer worker:
```bash
docker-compose up --build
```
*Add `-d` to run in detached background mode.*

- **Infrastructure Health Checks**:
  - Zookeeper starts and reports status healthy (`cub zk-ready`).
  - Kafka waits for Zookeeper and reports status healthy (`kafka-topics --bootstrap-server localhost:9092 --list`).
  - MySQL starts and reports status healthy (`mysqladmin ping`).
  - API and Consumer services wait until both Kafka and MySQL are healthy before starting.

---

## 🔍 End-to-End Verification Playbook

### Step 1: Fire a post liked activity event
```bash
curl -i -X POST http://localhost:3000/api/user-activity-events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "user_liked_post",
    "payload": {
      "user_id": "11111111-1111-1111-1111-111111111111",
      "post_id": "33333333-3333-3333-3333-333333333333",
      "liked_by_user_id": "22222222-2222-2222-2222-222222222222"
    }
  }'
```
- Expect `202 Accepted` response with an `event_id`.
- Check consumer logs (`docker logs consumer-service`):
  `Processing event_type: user_liked_post, event_id: ...`
  `Stored notification ...`

### Step 2: Fetch unread notifications
```bash
curl -i http://localhost:3000/api/users/11111111-1111-1111-1111-111111111111/notifications
```
- Expect `200 OK` with a JSON array listing the notification, indicating that the post was liked.

### Step 3: Test Idempotency (Re-publish duplicate Kafka event)
Simulate consumer restart or network retry by publishing the same event again (we'll capture the consumer processing a duplicate message with the same `event_id`). 
To do this manually, send a payload containing the exact same `event_id` directly, or simulate it. The unique index in MySQL on `processed_event_id` will catch it.
If we inspect consumer logs on duplicates, we see:
`Skipped duplicate event message. Event ID: ...`
The container does not crash, and the offset commits.

### Step 4: Mark Notification as Read
Find the `notification_id` from the GET query output in Step 2:
```bash
curl -i -X PATCH http://localhost:3000/api/notifications/<notification_id>/read
```
- Expect `204 No Content`.
- Re-run the GET request in Step 2; the notification will no longer appear (since status is now `'read'`).
- If you request the same PATCH again or with a random UUID, expect `404 Not Found`.
