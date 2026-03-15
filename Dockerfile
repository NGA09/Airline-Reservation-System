# syntax=docker/dockerfile:1
# BuildKit required for cache mounts. Use: DOCKER_BUILDKIT=1 docker compose build
FROM golang:1.24-alpine AS builder
ENV GOTOOLCHAIN=local
WORKDIR /app
COPY go.mod go.sum ./
# Retry go mod download (transient proxy.golang.org EOF errors)
RUN --mount=type=cache,target=/go/pkg/mod \
    for i in 1 2 3 4 5; do go mod download && exit 0; sleep 10; done; exit 1
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -o /bin/auth-service ./services/auth-service && \
    CGO_ENABLED=0 go build -o /bin/flight-service ./services/flight-service && \
    CGO_ENABLED=0 go build -o /bin/inventory-service ./services/inventory-service && \
    CGO_ENABLED=0 go build -o /bin/booking-service ./services/booking-service && \
    CGO_ENABLED=0 go build -o /bin/payment-service ./services/payment-service && \
    CGO_ENABLED=0 go build -o /bin/notification-service ./services/notification-service && \
    CGO_ENABLED=0 go build -o /bin/api-gateway ./services/api-gateway

FROM alpine:3.19 AS auth-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/auth-service .
EXPOSE 50051
ENTRYPOINT ["./auth-service"]

FROM alpine:3.19 AS flight-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/flight-service .
EXPOSE 50051
ENTRYPOINT ["./flight-service"]

FROM alpine:3.19 AS inventory-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/inventory-service .
EXPOSE 50051
ENTRYPOINT ["./inventory-service"]

FROM alpine:3.19 AS booking-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/booking-service .
EXPOSE 50051
ENTRYPOINT ["./booking-service"]

FROM alpine:3.19 AS payment-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/payment-service .
EXPOSE 50051
ENTRYPOINT ["./payment-service"]

FROM alpine:3.19 AS notification-service
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/notification-service .
ENTRYPOINT ["./notification-service"]

FROM alpine:3.19 AS api-gateway
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /bin/api-gateway .
EXPOSE 8080
ENTRYPOINT ["./api-gateway"]
