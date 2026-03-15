package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	authv1 "airline-booking/api-proto/auth/v1"
	bookingv1 "airline-booking/api-proto/booking/v1"
	flightv1 "airline-booking/api-proto/flight/v1"
	inventoryv1 "airline-booking/api-proto/inventory/v1"
	paymentv1 "airline-booking/api-proto/payment/v1"
	"airline-booking/common/auth"
	"airline-booking/common/logger"
	"airline-booking/common/tracing"
)

var (
	authConn      *grpc.ClientConn
	flightConn    *grpc.ClientConn
	inventoryConn *grpc.ClientConn
	bookingConn   *grpc.ClientConn
	paymentConn   *grpc.ClientConn
	jwtManager    *auth.Manager
	logEntry      *logrus.Entry

	httpRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "http_requests_total", Help: "Total HTTP requests"},
		[]string{"method", "path", "code"},
	)
)

func init() {
	prometheus.MustRegister(httpRequestsTotal)
}

func main() {
	port := flag.Int("port", 8080, "HTTP port")
	authAddr := flag.String("auth", "localhost:50051", "Auth service address")
	flightAddr := flag.String("flight", "localhost:50052", "Flight service address")
	inventoryAddr := flag.String("inventory", "localhost:50053", "Inventory service address")
	bookingAddr := flag.String("booking", "localhost:50054", "Booking service address")
	paymentAddr := flag.String("payment", "localhost:50055", "Payment service address")
	jwtSecret := flag.String("jwt-secret", "change-me", "JWT secret")
	flag.Parse()
	if e := os.Getenv("AUTH_ADDR"); e != "" {
		*authAddr = e
	}
	if e := os.Getenv("FLIGHT_ADDR"); e != "" {
		*flightAddr = e
	}
	if e := os.Getenv("INVENTORY_ADDR"); e != "" {
		*inventoryAddr = e
	}
	if e := os.Getenv("BOOKING_ADDR"); e != "" {
		*bookingAddr = e
	}
	if e := os.Getenv("PAYMENT_ADDR"); e != "" {
		*paymentAddr = e
	}
	if e := os.Getenv("JWT_SECRET"); e != "" {
		*jwtSecret = e
	}

	logEntry = logger.New("api-gateway")
	jwtManager = auth.NewManager(*jwtSecret, 24*time.Hour)

	if endpoint := os.Getenv("JAEGER_ENDPOINT"); endpoint != "" {
		shutdown, err := tracing.InitTracer("api-gateway", endpoint)
		if err != nil {
			log.Printf("tracing init: %v", err)
		} else {
			defer shutdown(context.Background())
		}
	}

	var err error
	authConn, err = grpc.Dial(*authAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial auth: %v", err)
	}
	defer authConn.Close()

	flightConn, err = grpc.Dial(*flightAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial flight: %v", err)
	}
	defer flightConn.Close()

	inventoryConn, err = grpc.Dial(*inventoryAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial inventory: %v", err)
	}
	defer inventoryConn.Close()

	bookingConn, err = grpc.Dial(*bookingAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial booking: %v", err)
	}
	defer bookingConn.Close()

	paymentConn, err = grpc.Dial(*paymentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial payment: %v", err)
	}
	defer paymentConn.Close()

	r := mux.NewRouter()
	r.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }).Methods("GET")
	r.Handle("/metrics", promhttp.Handler()).Methods("GET")
	r.Use(metricsMiddleware)
	r.Use(correlationMiddleware)
	r.HandleFunc("/api/auth/register", handleRegister).Methods("POST")
	r.HandleFunc("/api/auth/login", handleLogin).Methods("POST")
	r.HandleFunc("/api/flights", handleSearchFlights).Methods("GET")
	r.HandleFunc("/api/flights/{id}", handleGetFlight).Methods("GET")
	r.HandleFunc("/api/flights/{id}/seats", handleGetSeats).Methods("GET")
	r.HandleFunc("/api/bookings", handleCreateBooking).Methods("POST")
	r.HandleFunc("/api/bookings/{id}", handleGetBooking).Methods("GET")
	r.HandleFunc("/api/bookings/{id}/payment", handleGetPayment).Methods("GET")

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("api-gateway listening on %s", addr)
	if err := http.ListenAndServe(addr, r); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
}

type contextKey string

const requestIDKey contextKey = "request_id"

func metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(wrapped, r)
		httpRequestsTotal.WithLabelValues(r.Method, r.URL.Path, fmt.Sprintf("%d", wrapped.statusCode)).Inc()
	})
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func correlationMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := r.Header.Get("X-Correlation-ID")
		if rid == "" {
			rid = uuid.New().String()
		}
		ctx := context.WithValue(r.Context(), requestIDKey, rid)
		w.Header().Set("X-Correlation-ID", rid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func getRequestID(ctx context.Context) string {
	if v := ctx.Value(requestIDKey); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return uuid.New().String()
}

func withCorrelationMetadata(ctx context.Context) context.Context {
	rid := getRequestID(ctx)
	return metadata.AppendToOutgoingContext(ctx, "correlation-id", rid)
}

func requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(map[string]string{"error": "missing or invalid authorization"})
			return
		}
		token := strings.TrimPrefix(authHeader, "Bearer ")
		claims, err := jwtManager.Validate(token)
		if err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(map[string]string{"error": "invalid token"})
			return
		}
		ctx := context.WithValue(r.Context(), "user_id", claims.UserID)
		next.ServeHTTP(w, r.WithContext(ctx))
	}
}

func handleRegister(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := authv1.NewAuthServiceClient(authConn)
	resp, err := client.Register(r.Context(), &authv1.RegisterRequest{Email: body.Email, Password: body.Password})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"user_id": resp.UserId, "message": resp.Message})
}

func handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := authv1.NewAuthServiceClient(authConn)
	resp, err := client.Login(r.Context(), &authv1.LoginRequest{Email: body.Email, Password: body.Password})
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"user_id": resp.UserId, "token": resp.Token, "expires_at": fmt.Sprintf("%d", resp.ExpiresAt)})
}

func handleSearchFlights(w http.ResponseWriter, r *http.Request) {
	origin := r.URL.Query().Get("origin")
	destination := r.URL.Query().Get("destination")
	date := r.URL.Query().Get("date")
	if origin == "" || destination == "" || date == "" {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "origin, destination, date required"})
		return
	}
	client := flightv1.NewFlightServiceClient(flightConn)
	resp, err := client.SearchFlights(r.Context(), &flightv1.SearchFlightsRequest{Origin: origin, Destination: destination, Date: date})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp.Flights)
}

func handleGetFlight(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := flightv1.NewFlightServiceClient(flightConn)
	resp, err := client.GetFlight(r.Context(), &flightv1.GetFlightRequest{FlightId: id})
	if err != nil || resp.Flight == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp.Flight)
}

func handleGetSeats(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := inventoryv1.NewInventoryServiceClient(inventoryConn)
	resp, err := client.GetSeatAvailability(r.Context(), &inventoryv1.GetSeatAvailabilityRequest{FlightId: id})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp.Seats)
}

func handleCreateBooking(w http.ResponseWriter, r *http.Request) {
	requireAuth(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			FlightID       string   `json:"flight_id"`
			PassengerNames []string `json:"passenger_names"`
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		userID := r.Context().Value("user_id").(string)
		client := bookingv1.NewBookingServiceClient(bookingConn)
		ctx := withCorrelationMetadata(r.Context())
		resp, err := client.CreateBooking(ctx, &bookingv1.CreateBookingRequest{
			FlightId:       body.FlightID,
			UserId:         userID,
			PassengerNames: body.PassengerNames,
		})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"booking_id": resp.BookingId, "saga_id": resp.SagaId, "status": resp.Status, "message": resp.Message,
		})
	}).ServeHTTP(w, r)
}

func handleGetBooking(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := bookingv1.NewBookingServiceClient(bookingConn)
	resp, err := client.GetBooking(r.Context(), &bookingv1.GetBookingRequest{BookingId: id})
	if err != nil || resp.BookingId == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"booking_id": resp.BookingId, "flight_id": resp.FlightId, "user_id": resp.UserId, "status": resp.Status, "seat_id": resp.SeatId, "saga_id": resp.SagaId,
	})
}

func handleGetPayment(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	client := paymentv1.NewPaymentServiceClient(paymentConn)
	resp, err := client.GetPaymentStatus(r.Context(), &paymentv1.GetPaymentStatusRequest{BookingId: id})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"payment_id": resp.PaymentId, "status": resp.Status, "amount_cents": resp.AmountCents,
	})
}
