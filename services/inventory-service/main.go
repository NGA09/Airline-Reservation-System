package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"

	"airline-booking/api-proto/inventory/v1"
	"airline-booking/common/logger"
	"airline-booking/common/kafka"
	"airline-booking/services/inventory-service/consumer"
	"airline-booking/services/inventory-service/repository"
	"airline-booking/services/inventory-service/server"
)

func main() {
	port := flag.Int("port", 50051, "gRPC port")
	connStr := flag.String("db", "postgres://postgres:postgres@localhost:5432/inventory?sslmode=disable", "DB connection string")
	redisAddr := flag.String("redis", "localhost:6379", "Redis address")
	kafkaBroker := flag.String("kafka", "localhost:9092", "Kafka broker")
	flag.Parse()
	if e := os.Getenv("DB_URL"); e != "" {
		*connStr = e
	}
	if e := os.Getenv("REDIS_ADDR"); e != "" {
		*redisAddr = e
	}
	if e := os.Getenv("KAFKA_BROKERS"); e != "" {
		*kafkaBroker = e
	}

	logEntry := logger.New("inventory-service")

	db, err := sql.Open("pgx", *connStr)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		log.Fatalf("ping db: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		logEntry.WithError(err).Warn("redis ping failed (continuing)")
	}

	repo := repository.New(db, rdb, logEntry)
	if err := repo.Migrate(); err != nil {
		log.Fatalf("migrate: %v", err)
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	grpcServer := grpc.NewServer()
	healthgrpc.RegisterHealthServer(grpcServer, health.NewServer())
	inventoryv1.RegisterInventoryServiceServer(grpcServer, server.New(repo, logEntry))

	// Kafka producer for SeatReserved (publish to booking.events so Booking service consumes)
	bookingProducer := kafka.NewProducer([]string{*kafkaBroker}, "booking.events")
	defer bookingProducer.Close()

	// Kafka consumer for BookingStarted
	bookingConsumer := consumer.NewBookingConsumer(*kafkaBroker, repo, logEntry, bookingProducer)
	go bookingConsumer.Run(context.Background())

	// Reconciliation: release seats whose Redis lock has expired
	go runReconciliation(context.Background(), repo, logEntry)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("serve: %v", err)
		}
	}()

	logEntry.Infof("inventory-service listening on :%d", *port)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	bookingConsumer.Close()
	grpcServer.GracefulStop()
}

func runReconciliation(ctx context.Context, repo *repository.Repository, log *logrus.Entry) {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			locked, err := repo.GetLockedSeats(ctx)
			if err != nil {
				log.WithError(err).Warn("reconciliation: get locked seats")
				continue
			}
			for _, row := range locked {
				exists, err := repo.ExistsSeatLock(ctx, row.SagaID)
				if err != nil {
					continue
				}
				if exists {
					continue
				}
				released, _, _, _ := repo.ReleaseSeatBySagaID(ctx, row.SagaID)
				if released {
					log.WithField("saga_id", row.SagaID).WithField("flight_id", row.FlightID).WithField("seat_id", row.SeatID).
						Info("reconciliation: released stale seat lock")
				}
			}
		}
	}
}
