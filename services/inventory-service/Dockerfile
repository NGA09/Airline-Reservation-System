FROM golang:1.24-alpine AS builder
ENV GOTOOLCHAIN=local
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /inventory-service ./services/inventory-service

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /inventory-service .
EXPOSE 50051
ENTRYPOINT ["./inventory-service"]
