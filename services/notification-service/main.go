package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"airline-booking/common/logger"
	"airline-booking/services/notification-service/consumer"
)

func main() {
	kafkaBroker := flag.String("kafka", "localhost:9092", "Kafka broker")
	healthPort := flag.String("health-port", "8080", "HTTP port for /health")
	flag.Parse()
	if e := os.Getenv("KAFKA_BROKERS"); e != "" {
		*kafkaBroker = e
	}
	if e := os.Getenv("HEALTH_PORT"); e != "" {
		*healthPort = e
	}

	logEntry := logger.New("notification-service")

	nc := consumer.NewNotificationConsumer([]string{*kafkaBroker}, logEntry)
	go nc.Run(context.Background())

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	go func() {
		if err := http.ListenAndServe(":"+*healthPort, mux); err != nil {
			logEntry.WithError(err).Warn("health server")
		}
	}()

	logEntry.Info("notification-service consuming booking.events")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	nc.Close()
}
