# Airline Reservation Platform

Cloud-native airline reservation platform with **microservices**, **gRPC**, **Kafka**, and **Saga**-based distributed transactions. See [PROJECT_PLAN.md](PROJECT_PLAN.md) for the full architecture.

## Prerequisites

- **Go 1.21+**
- **PostgreSQL** (one DB per service, or one server with multiple databases)
- **Kafka** (e.g. local or Strimzi on Kubernetes)
- **Redis** (for seat lock TTL; optional for local run if inventory can start without it)
- **protoc** (for regenerating protos): [Protocol Buffers](https://grpc.io/docs/protoc-installation/)

## Quick Start (local)

### 1. Start infrastructure

```bash
# Example: start Postgres, Kafka, Redis (e.g. via Docker)
docker run -d --name postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:15
docker run -d --name redis -p 6379:6379 redis:7
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
# Create databases: auth, flight, inventory, booking, payment
createdb -h localhost -U postgres auth flight inventory booking payment
```

### 2. Generate protobuf (if not already done)

```bash
make proto-gen
# Or on Windows without make:
# go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
# go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
# Then run protoc for each .proto in api-proto/
```

### 3. Build and run services

Run each service in a separate terminal (or use a process manager). Use **different ports** for each gRPC service when running on one machine:

```bash
go build -o bin/auth-service ./services/auth-service
go build -o bin/flight-service ./services/flight-service
go build -o bin/inventory-service ./services/inventory-service
go build -o bin/booking-service ./services/booking-service
go build -o bin/payment-service ./services/payment-service
go build -o bin/notification-service ./services/notification-service
go build -o bin/api-gateway ./services/api-gateway

# Terminals 1–7 (example with default DB and Kafka):
./bin/auth-service -port 50051 -db "postgres://postgres:postgres@localhost:5432/auth?sslmode=disable"
./bin/flight-service -port 50052 -db "postgres://postgres:postgres@localhost:5432/flight?sslmode=disable"
./bin/inventory-service -port 50053 -db "postgres://postgres:postgres@localhost:5432/inventory?sslmode=disable" -redis localhost:6379 -kafka localhost:9092
./bin/booking-service -port 50054 -db "postgres://postgres:postgres@localhost:5432/booking?sslmode=disable" -kafka localhost:9092
./bin/payment-service -port 50055 -db "postgres://postgres:postgres@localhost:5432/payment?sslmode=disable" -kafka localhost:9092
./bin/notification-service -kafka localhost:9092
./bin/api-gateway -port 8080 -auth localhost:50051 -flight localhost:50052 -inventory localhost:50053 -booking localhost:50054 -payment localhost:50055
```

### 4. Use the API

- **Register:** `POST http://localhost:8080/api/auth/register`  
  Body: `{"email":"u@example.com","password":"secret"}`
- **Login:** `POST http://localhost:8080/api/auth/login`  
  Body: `{"email":"u@example.com","password":"secret"}`  
  Use the returned `token` in `Authorization: Bearer <token>` for protected routes.
- **Search flights:** `GET http://localhost:8080/api/flights?origin=JFK&destination=LAX&date=2025-06-01`
- **Get flight:** `GET http://localhost:8080/api/flights/<flight_id>`
- **Get seats:** `GET http://localhost:8080/api/flights/<flight_id>/seats`
- **Create booking:** `POST http://localhost:8080/api/bookings`  
  Headers: `Authorization: Bearer <token>`  
  Body: `{"flight_id":"<id>","passenger_names":["Alice"]}`
- **Get booking:** `GET http://localhost:8080/api/bookings/<booking_id>`
- **Get payment:** `GET http://localhost:8080/api/bookings/<booking_id>/payment`

**Windows (PowerShell):** `curl` is an alias for `Invoke-WebRequest` with different syntax. Use `Invoke-RestMethod` or `curl.exe` for curl-style calls, e.g. `Invoke-RestMethod -Uri http://localhost:8080/api/flights -Method Get`.

## Saga flow

1. **Client** → API Gateway → **Booking Service** (CreateBooking).
2. Booking Service publishes **BookingStarted** to `booking.events`.
3. **Inventory Service** consumes BookingStarted → reserves seat → publishes **SeatReserved**.
4. **Payment Service** consumes SeatReserved → processes payment → publishes **PaymentCompleted** or **PaymentFailed**.
5. **Booking Service** consumes SeatReserved (update state) and PaymentCompleted → confirms booking; or PaymentFailed → marks FAILED.
6. **Inventory Service** consumes PaymentFailed → releases seat (compensation).
7. **Notification Service** consumes SeatReserved, PaymentCompleted, PaymentFailed for notifications.

## Project layout

- `api-proto/` – Protocol Buffers and generated Go (flight, inventory, booking, payment, auth, events).
- `common/` – Shared packages: logger, auth (JWT), kafka, tracing, idempotency, outbox.
- `services/` – api-gateway, auth-service, flight-service, inventory-service, booking-service, payment-service, notification-service.
- `deploy/k8s/` – Kubernetes namespace, ConfigMap, and Kafka topic notes.
- `test/` – integration, e2e, load test placeholders.

## Docker Compose

Run the full stack (Postgres, Redis, Kafka, and all 7 services) with:

```bash
docker compose up -d --build
```

**Faster builds:** The repo uses a single `Dockerfile` that builds all 7 Go services in one go (one `go mod download`, shared build cache). Enable **BuildKit** for cache mounts and quicker rebuilds:

```bash
# Windows (PowerShell)
$env:DOCKER_BUILDKIT=1; docker compose up -d --build

# Linux/macOS
DOCKER_BUILDKIT=1 docker compose up -d --build
```

You can also set `DOCKER_BUILDKIT=1` in your shell profile or in Docker Desktop (Settings → Docker Engine). A `.dockerignore` is included to keep build context small.

- **API:** http://localhost:8080 (register, login, flights, bookings).
- **Postgres:** localhost:5432 (user `postgres`, password `postgres`; databases: `auth`, `flight`, `inventory`, `booking`, `payment`).
- **Kafka:** localhost:9092.
- **Redis:** localhost:6379.
- **gRPC:** auth 50051, flight 50052, inventory 50053, booking 50054, payment 50055.

Bring down and remove volumes:

```bash
docker compose down -v
```

## Build and test

```bash
make build   # proto-gen + build all services into bin/
make test   # go test ./...
```

Docker images (single Dockerfile with targets; use BuildKit for cache):

```bash
DOCKER_BUILDKIT=1 docker build -t airline-booking/api-gateway:latest --target api-gateway -f Dockerfile .
# Targets: auth-service, flight-service, inventory-service, booking-service, payment-service, notification-service, api-gateway
```

## Logging (OpenObserve)

The stack sends application logs to **OpenObserve** (single-node observability UI) when `OPENOBSERVE_URL` is set.

- **With Docker Compose:** The compose file includes **openobserve**. App services have `OPENOBSERVE_URL=http://openobserve:5080` and credentials set; logs are sent there in addition to stdout.
- **OpenObserve UI:** http://localhost:5080 — login with **root@example.com** / **Complexpass#123** (change for production). Go to **Logs** to search and filter by `service`, `level`, time range, etc.
- **Without OpenObserve:** Leave `OPENOBSERVE_URL` unset; logs only go to stdout and `docker compose logs`.

## Configuration

- **DB:** Each service uses `-db` (or env) for its own PostgreSQL connection string.
- **Kafka:** `-kafka` (e.g. `localhost:9092`).
- **Redis:** Inventory service uses `-redis` for seat lock TTL.
- **JWT:** API Gateway uses `-jwt-secret` (must match Auth Service in production).
- **OpenObserve:** Set `OPENOBSERVE_URL` (e.g. `http://openobserve:5080`), and optionally `OPENOBSERVE_ORG` (default `default`), `OPENOBSERVE_STREAM` (default `logs`), `OPENOBSERVE_USER`, `OPENOBSERVE_PASSWORD` for basic auth; the common logger sends logs via the JSON API when `OPENOBSERVE_URL` is set.

