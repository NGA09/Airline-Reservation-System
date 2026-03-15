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

	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"

	"airline-booking/api-proto/payment/v1"
	"airline-booking/common/kafka"
	"airline-booking/common/logger"
	"airline-booking/services/payment-service/consumer"
	"airline-booking/services/payment-service/repository"
	"airline-booking/services/payment-service/server"
)

func main() {
	port := flag.Int("port", 50051, "gRPC port")
	connStr := flag.String("db", "postgres://postgres:postgres@localhost:5432/payment?sslmode=disable", "DB connection string")
	kafkaBroker := flag.String("kafka", "localhost:9092", "Kafka broker")
	flag.Parse()
	if e := os.Getenv("DB_URL"); e != "" {
		*connStr = e
	}
	if e := os.Getenv("KAFKA_BROKERS"); e != "" {
		*kafkaBroker = e
	}

	logEntry := logger.New("payment-service")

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

	producer := kafka.NewProducer([]string{*kafkaBroker}, "booking.events")
	defer producer.Close()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	grpcServer := grpc.NewServer()
	healthgrpc.RegisterHealthServer(grpcServer, health.NewServer())
	paymentv1.RegisterPaymentServiceServer(grpcServer, server.New(repo, logEntry))

	pc := consumer.NewPaymentConsumer([]string{*kafkaBroker}, repo, producer, logEntry)
	go pc.Run(context.Background())

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("serve: %v", err)
		}
	}()

	logEntry.Infof("payment-service listening on :%d", *port)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	pc.Close()
	grpcServer.GracefulStop()
}
