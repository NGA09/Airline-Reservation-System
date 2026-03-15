# Enterprise Project Plan: Airline Reservation Platform (Microservices + Saga) — REVISED

## 1. System Overview

This project implements a **cloud-native airline reservation platform** using a **microservices architecture** with **gRPC APIs**, **Kafka event streaming**, and **Saga-based distributed transactions**.

The system models a simplified airline booking workflow where users search flights, reserve seats, process payments, and confirm reservations.

The architecture prioritizes:

* **service isolation**
* **event-driven communication**
* **resilience**
* **data ownership**
* **observability**
* **scalability**

The platform runs locally on **Kubernetes (Minikube)** to simulate production orchestration.

---

## 2. Technology Stack

### Backend

* **Language:** Go 1.21+
* **API Protocol:** gRPC
* **Serialization:** Protocol Buffers (gRPC and Kafka events)

### Messaging

* **Event Streaming:** Apache Kafka
* **Kubernetes Operator:** Strimzi

### Databases

* **Primary Storage:** PostgreSQL (one database per service)
* **Caching / Seat Lock TTL:** Redis

### Infrastructure

* **Containerization:** Docker
* **Orchestration:** Kubernetes (Minikube)
* **Ingress:** NGINX Ingress Controller

### Observability

* **Metrics:** Prometheus
* **Dashboards:** Grafana
* **Tracing:** OpenTelemetry + Jaeger
* **Logging:** Structured logging (Logrus or Zap)

---

## 3. Architectural Principles

### 3.1 Database per Service

Each microservice owns its **own database schema**. No service may directly access another service's database. Cross-service communication is via **gRPC** and **Kafka events**.

**Schema migrations:** Each service owns and applies its own migrations (e.g. golang-migrate or embedded SQL). Migrations run at service startup or via an init container in Kubernetes. Migration history is stored in the service's database.

---

### 3.2 Event-Driven Architecture

Services communicate asynchronously through **Kafka events**, enabling loose coupling, horizontal scalability, and resilience to partial failures.

---

### 3.3 Saga Pattern (Choreography)

Distributed transactions use **Saga choreography**. Each service reacts to domain events and publishes new events to advance or compensate the workflow.

#### 3.3.1 Saga Event Contract

| Event               | Publisher     | Consumers                    | Compensation / Failure handling        |
|---------------------|---------------|------------------------------|----------------------------------------|
| **BookingStarted**  | Booking       | Inventory                    | —                                      |
| **SeatReserved**    | Inventory     | Booking, Notification        | SeatReleased (Inventory)                |
| **SeatReleaseFailed** | Inventory   | Booking                       | Alert / reconciliation                 |
| **PaymentCompleted** | Payment     | Booking, Notification        | RefundRequested → RefundCompleted      |
| **PaymentFailed**   | Payment       | Booking, Inventory, Notification | Inventory consumes → **SeatReleased** |
| **BookingConfirmed**| Booking       | Notification                 | —                                      |
| **BookingFailed**   | Booking       | Notification                 | —                                      |
| **SeatReleased**    | Inventory     | Booking (optional ack)       | —                                      |

**Failure flow (e.g. payment fails):** Payment Service publishes `PaymentFailed`. Inventory Service consumes it and releases the seat (publishes `SeatReleased`). Booking Service consumes `PaymentFailed`, marks booking as FAILED, and may publish `BookingFailed`. Notification Service sends failure alerts.

---

### 3.4 Idempotent Event Processing

Kafka guarantees **at-least-once delivery**. All consumers must be **idempotent**.

Each service maintains a **processed_events** table (or equivalent) keyed by **event_id** (and optionally saga_id) to skip duplicate processing. Before applying an event, the consumer checks this table; if the event_id exists, the event is acknowledged without reprocessing.

---

### 3.5 Transactional Outbox Pattern

To keep database state and Kafka publishing consistent:

1. Service writes business data and the outbound event in a **single transaction** (business table + outbox table).
2. A separate **outbox publisher** (in-process, same service) periodically polls the outbox table (e.g. every 1–5 seconds), publishes to Kafka, and marks rows as published or deletes them.

This ensures **atomic DB + event publishing** and no events lost on crash before publish.

---

### 3.6 Correlation and Traceability

Every request and event carries:

* **Correlation ID** (request-scoped)
* **Saga ID** (booking workflow)
* **Trace ID** (OpenTelemetry)

These propagate via **gRPC metadata** and **Kafka message headers** for end-to-end tracing.

---

## 4. Core Microservices

### 4.1 API Gateway

Entry point for all external clients.

**Responsibilities:**

* Route REST requests to internal gRPC services
* **JWT validation** (see § 4.2): Gateway validates JWT on every request; invalid or expired tokens are rejected with 401
* Request logging and **correlation ID** generation/injection
* Optional: rate limiting (future)

**Auth flow:** Auth Service issues JWTs (e.g. RS256 or HS256). API Gateway validates the JWT (signature, expiry, issuer). Backend gRPC services **do not** validate JWTs; they trust the Gateway and receive user identity (e.g. user_id) via gRPC metadata set by the Gateway after validation. Alternatively, if services must validate tokens themselves, the Gateway forwards the token in metadata and each service validates it (recommend Gateway-only validation for simplicity).

**REST → gRPC mapping:**

| Method | REST path                          | Backend gRPC service   | Notes                    |
|--------|------------------------------------|------------------------|--------------------------|
| POST   | /api/auth/register                 | Auth Service          | Body: email, password    |
| POST   | /api/auth/login                    | Auth Service          | Returns JWT              |
| GET    | /api/flights?origin=&destination=&date= | Flight Service   | Search flights           |
| GET    | /api/flights/:id                   | Flight Service        | Flight details           |
| GET    | /api/flights/:id/seats             | Inventory Service     | Seat availability        |
| POST   | /api/bookings                      | Booking Service       | Body: flight_id, pax…    |
| GET    | /api/bookings/:id                  | Booking Service       | Booking status           |
| GET    | /api/bookings/:id/payment          | Payment Service       | Payment status (if any)  |

Base path for Gateway: `localhost/api/...` (see § 10 Ingress).

---

### 4.2 Auth Service

**Responsibilities:** User registration, login, **JWT generation** (and optionally refresh), password hashing (bcrypt). JWTs are validated by the API Gateway (and optionally by gRPC interceptors if you choose per-service validation).

---

### 4.3 Flight Service

**Responsibilities:** Routes, aircraft, schedules, **flight search**. Example: search by route/date, get flight details. **Does not** manage seat inventory.

**Data tables:** `routes`, `aircraft`, `flights`.

---

### 4.4 Inventory Service

**Responsibilities:** Seat availability, reservation, release, and inventory per flight. Concurrency: **optimistic locking** and **unique constraints**. Seat states: `AVAILABLE`, `LOCKED`, `BOOKED`.

#### 4.4.1 Seat Lock (Redis + DB)

* **Authority:** PostgreSQL holds authoritative seat state. Redis is used only for **lock TTL** and fast "is this seat still locked?" checks.
* **Redis key scheme:** `seat_lock:{saga_id}` (value: seat IDs or JSON for that saga), or per-seat `seat_lock:{flight_id}:{seat_id}` with value `saga_id`. TTL: **e.g. 5–15 minutes** (configurable).
* **Lock lifecycle:** On `BookingStarted`, Inventory reserves seat in DB (state LOCKED) and sets Redis key with TTL. On `SeatReserved` success path, seat moves to BOOKED and Redis key is deleted (or left to expire). On `PaymentFailed` (or timeout), Inventory releases seat in DB and deletes Redis key.
* **Release responsibility:** Locks are released by (1) **explicit events** (`PaymentFailed` → release), and (2) **reconciliation job** that finds DB seats in LOCKED state whose Redis key has expired or whose saga is timed out, and releases them. Redis TTL is a safety net; the reconciliation job is the source of truth for stale locks.

---

### 4.5 Booking Service

**Responsibilities:** Start booking workflow, coordinate Saga, maintain booking status. **Initiates the Saga** (publishes `BookingStarted`).

**Booking states:** `PENDING`, `CONFIRMED`, `FAILED`, `CANCELLED`.

---

### 4.6 Payment Service

**Responsibilities:** Payment authorization, capture, refunds, and emitting payment events. Payment processing is **simulated** (no real gateway). **Sensitive payment data is not stored** (PCI scope minimized).

---

### 4.7 Notification Service

**Responsibilities:** Consume booking and payment events; send confirmation, payment-failure, and seat-reservation notifications. Demonstrates **event-driven extensibility**.

---

## 5. Kafka Event Architecture

### 5.1 Topics and Topology

Topics are created via **Strimzi KafkaTopic** CRs (no reliance on auto-create in production). Suggested topics:

* `booking.events`
* `inventory.events`
* `payment.events`
* `notification.events` (if used for fan-out)
* DLTs: `booking.dlt`, `inventory.dlt`, `payment.dlt`

**Partitioning:** Partition by **saga_id** (or booking_id) so that all events for one booking are ordered within a partition. This preserves ordering for Saga steps.

**Consumer groups:** One per service (e.g. `booking-service`, `inventory-service`, `payment-service`, `notification-service`). Replication factor and retention (e.g. 7 days) are set in KafkaTopic/Strimzi config.

### 5.2 Event Serialization and Schema

* **Format:** Protocol Buffers (consistent with gRPC; shared `api-proto/events/v1`).
* **Envelope:** All events use a common envelope (see § 6). **Partitioning key** for produce: `saga_id`.
* **Versioning:** `event_version` in envelope supports schema evolution; consumers can ignore unknown versions or route to DLT.

### 5.3 Example Flows

**Successful booking:**  
Client → Booking Service → `BookingStarted` → Inventory (reserve) → `SeatReserved` → Payment (process) → `PaymentCompleted` → Booking (confirm) → `BookingConfirmed` → Notification.

**Payment failure:**  
Payment → `PaymentFailed` → Inventory (release seat, publish `SeatReleased`); Booking (mark FAILED); Notification (alert).

---

## 6. Event Schema Design

All events share a common envelope (e.g. in Protobuf):

* `event_id` (unique)
* `event_type` (string/enum)
* `event_version` (int)
* `timestamp`
* `saga_id`
* `correlation_id`
* `trace_id` (optional)
* `payload` (oneof or bytes for typed event payloads)

Benefits: versioning, tracing, and consistent handling (routing, DLT) across services.

---

## 7. Data Consistency Strategy

**Eventual consistency** across services; **strong consistency** only within each service's database.

**Overselling prevention:** Seat reservation is **atomic** in Inventory (DB + optimistic locking); short lock TTL; reconciliation job cleans stale locks; idempotent handling of `BookingStarted`/`SeatReserved`/`PaymentFailed` so double-processing does not double-release or double-reserve.

---

## 8. Reliability Patterns

* **Consumer retries:** Transient failures retried with **exponential backoff**; after max retries, event is sent to **Dead Letter Topic** (e.g. `booking.dlt`).
* **Dead Letter Topics:** Unrecoverable events stored for inspection and optional replay.
* **Graceful shutdown:** Consumers stop polling and complete in-flight processing before exit.
* **Reconciliation jobs:** Periodic jobs for stale seat locks, incomplete Saga states, and payment/booking mismatches (see § 4.4.1).
* **Idempotency key:** `processed_events` table keyed by `event_id` (and optionally `(event_id, saga_id)` per consumer) to avoid duplicate processing.

---

## 9. Observability

### 9.1 Logging

Structured logs with `service`, `request_id`, `saga_id`, `event_id`, `level`, `message`. Example: `{ "service": "booking-service", "saga_id": "9a21", "event": "PaymentCompleted", "status": "confirmed" }`.

### 9.2 Metrics (Prometheus)

Examples: `booking_requests_total`, `booking_success_total`, `payment_failures_total`, `kafka_consumer_lag`, `grpc_latency_seconds`, `seat_lock_expirations`, `outbox_publish_errors_total`.

### 9.3 Distributed Tracing

OpenTelemetry across API Gateway, gRPC, and Kafka. Jaeger for visualizing Saga and request flows.

---

## 10. Kubernetes Deployment

### 10.1 Deployments and Services

* Each service runs as a Deployment (e.g. 2 replicas for booking-service). Internal access via **ClusterIP** (e.g. `booking-service:50051`).
* **Health checks:** Each service exposes:
  * **Liveness:** HTTP/grpc health probe (process up).
  * **Readiness:** Fails until DB (and optionally Kafka) connectivity is OK so traffic is not sent before dependencies are ready.

### 10.2 Configuration and Secrets

* **ConfigMaps:** Kafka broker list, service ports, Redis address, feature flags. No secrets in ConfigMaps.
* **Secrets:** DB connection strings (per service), Kafka credentials (if required), JWT signing key (or Auth Service secret), Redis password (if used). Mounted as env or files; never committed. In production, consider a secret manager (e.g. Vault) with K8s integration.

### 10.3 Ingress

NGINX Ingress exposes the API Gateway:

* `localhost/api/flights`, `localhost/api/bookings`, `localhost/api/auth/...`, etc.

---

## 11. Project Directory Structure

```
.
├── api-proto/
│   ├── flight/v1
│   ├── inventory/v1
│   ├── booking/v1
│   ├── payment/v1
│   └── events/v1
├── common/
│   ├── auth/
│   ├── kafka/
│   ├── logger/
│   ├── tracing/
│   ├── idempotency/
│   └── outbox/
├── services/
│   ├── api-gateway/
│   ├── auth-service/
│   ├── flight-service/
│   ├── inventory-service/
│   ├── booking-service/
│   ├── payment-service/
│   └── notification-service/
├── deploy/
│   ├── k8s/          # Manifests, Strimzi KafkaTopic CRs
│   └── helm/
├── test/
│   ├── integration/  # Testcontainers: Postgres, Kafka, Redis
│   ├── e2e/          # Full flow vs Minikube or compose
│   └── load/
└── Makefile          # build, test, proto-gen, docker-build, k8s-deploy, etc.
```

---

## 12. Testing Strategy

* **Unit:** Business logic, repositories, event handlers with mocks for DB/Kafka/Redis.
* **Integration:** gRPC endpoints, DB, Kafka producers/consumers, outbox publisher. Use **Testcontainers** for Postgres, Kafka, and Redis per test run.
* **E2E:** Full user flow (search → create booking → reserve → pay → confirm) against Minikube or a docker-compose stack. Include **failure scenarios:** seat unavailable, payment rejected, duplicate event (idempotency), and payment failure → seat released.
* **Load:** Concurrent bookings to assert no overselling, inventory consistency, and acceptable latency.

---

## 13. Future Enhancements

Dynamic pricing, fare classes, ticket issuance, Temporal-based Saga orchestration, multi-region deployment, rate limiting at Gateway, caching of flight search results (with cache key and TTL defined).

---

## 14. Learning Objectives

Enterprise-grade skills: microservices, event-driven design, distributed transactions (Saga), Kubernetes, resilient messaging, observability, and scalable service design.
