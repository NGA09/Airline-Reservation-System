package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"

	"airline-booking/api-proto/auth/v1"
	"airline-booking/common/logger"
	"airline-booking/services/auth-service/repository"
	"airline-booking/services/auth-service/server"
)

func main() {
	port := flag.Int("port", 50051, "gRPC port")
	dbConn := flag.String("db", "postgres://postgres:postgres@localhost:5432/auth?sslmode=disable", "DB connection string")
	jwtSecret := flag.String("jwt-secret", "change-me", "JWT signing secret (must match api-gateway)")
	flag.Parse()
	if e := os.Getenv("DB_URL"); e != "" {
		*dbConn = e
	}
	if e := os.Getenv("JWT_SECRET"); e != "" {
		*jwtSecret = e
	}
	connStr := dbConn

	logEntry := logger.New("auth-service")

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

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	healthgrpc.RegisterHealthServer(srv, health.NewServer())
	authv1.RegisterAuthServiceServer(srv, server.New(repo, logEntry, *jwtSecret))

	logEntry.Infof("auth-service listening on :%d", *port)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
