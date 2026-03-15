package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"

	"airline-booking/api-proto/booking/v1"
	"airline-booking/common/kafka"
	"airline-booking/common/logger"
	"airline-booking/common/outbox"
	"airline-booking/common/tracing"
	"airline-booking/services/booking-service/consumer"
	"airline-booking/services/booking-service/repository"
	"airline-booking/services/booking-service/server"
)

func main() {
	port := flag.Int("port", 50051, "gRPC port")
	metricsPort := flag.Int("metrics-port", 9090, "HTTP port for /metrics")
	connStr := flag.String("db", "postgres://postgres:postgres@localhost:5432/booking?sslmode=disable", "DB connection string")
	kafkaBroker := flag.String("kafka", "localhost:9092", "Kafka broker")
	flag.Parse()
	if e := os.Getenv("DB_URL"); e != "" {
		*connStr = e
	}
	if e := os.Getenv("KAFKA_BROKERS"); e != "" {
		*kafkaBroker = e
	}
	if e := os.Getenv("METRICS_PORT"); e != "" {
		if p, err := strconv.Atoi(e); err == nil {
			*metricsPort = p
		}
	}

	logEntry := logger.New("booking-service")

	if endpoint := os.Getenv("JAEGER_ENDPOINT"); endpoint != "" {
		shutdown, err := tracing.InitTracer("booking-service", endpoint)
		if err != nil {
			log.Printf("tracing init: %v", err)
		} else {
			defer shutdown(context.Background())
		}
	}

	db, err := sql.Open("pgx", *connStr)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		log.Fatalf("ping db: %v", err)
	}

	repo := repository.New(db)
	if err := repo.Migrate(); err != nil {
		log.Fatalf("migrate: %v", err)
	}

	outboxStore := outbox.NewStore(db, "outbox")
	if err := outboxStore.CreateTable(context.Background()); err != nil {
		log.Fatalf("outbox create table: %v", err)
	}

	producer := kafka.NewProducer([]string{*kafkaBroker}, "booking.events")
	defer producer.Close()
	dltProducer := kafka.NewProducer([]string{*kafkaBroker}, "booking.dlt")
	defer dltProducer.Close()

	bookingCreatedTotal := prometheus.NewCounter(prometheus.CounterOpts{Name: "booking_created_total", Help: "Total bookings created"})
	prometheus.MustRegister(bookingCreatedTotal)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	grpcServer := grpc.NewServer()
	healthgrpc.RegisterHealthServer(grpcServer, health.NewServer())
	bookingv1.RegisterBookingServiceServer(grpcServer, server.New(repo, outboxStore, logEntry, bookingCreatedTotal))

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	go func() {
		if err := http.ListenAndServe(fmt.Sprintf(":%d", *metricsPort), metricsMux); err != nil {
			logEntry.WithError(err).Warn("metrics server")
		}
	}()

	// Outbox poller: publish BookingStarted from outbox to Kafka
	go runOutboxPoller(context.Background(), outboxStore, producer, logEntry)

	bc := consumer.NewBookingConsumer([]string{*kafkaBroker}, repo, logEntry, producer, dltProducer)
	go bc.Run(context.Background())

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("serve: %v", err)
		}
	}()

	logEntry.Infof("booking-service listening on :%d", *port)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	bc.Close()
	grpcServer.GracefulStop()
}

type outboxPayload struct {
	SagaID        string   `json:"saga_id"`
	EventID       string   `json:"event_id"`
	CorrelationID string   `json:"correlation_id"`
	BookingID     string   `json:"booking_id"`
	FlightID      string   `json:"flight_id"`
	UserID        string   `json:"user_id"`
	PassengerIDs  []string `json:"passenger_ids"`
}

func runOutboxPoller(ctx context.Context, store *outbox.Store, producer *kafka.Producer, log *logrus.Entry) {
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			entries, err := store.FetchUnpublished(ctx, 10)
			if err != nil || len(entries) == 0 {
				continue
			}
			for _, e := range entries {
				var p outboxPayload
				if json.Unmarshal(e.Payload, &p) != nil {
					continue
				}
				body, _ := json.Marshal(map[string]interface{}{
					"booking_id": p.BookingID, "flight_id": p.FlightID, "user_id": p.UserID, "passenger_ids": p.PassengerIDs,
				})
				headers := map[string]string{
					"event_type": "BookingStarted", "event_id": p.EventID, "saga_id": p.SagaID,
				}
				if p.CorrelationID != "" {
					headers["correlation_id"] = p.CorrelationID
				}
				if err := producer.Publish(ctx, p.SagaID, body, headers); err != nil {
					log.WithError(err).WithField("outbox_id", e.ID).Error("outbox publish")
					continue
				}
				if err := store.MarkPublished(ctx, e.ID); err != nil {
					log.WithError(err).WithField("outbox_id", e.ID).Error("outbox mark published")
				}
			}
		}
	}
}
