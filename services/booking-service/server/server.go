package server

import (
	"context"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/metadata"

	"airline-booking/api-proto/booking/v1"
	"airline-booking/common/outbox"
	"airline-booking/services/booking-service/repository"
)

type Server struct {
	bookingv1.UnimplementedBookingServiceServer
	repo                 *repository.Repository
	outboxStore          *outbox.Store
	logger               *logrus.Entry
	bookingCreatedTotal  prometheus.Counter
}

func New(repo *repository.Repository, outboxStore *outbox.Store, logger *logrus.Entry, bookingCreatedTotal prometheus.Counter) *Server {
	return &Server{repo: repo, outboxStore: outboxStore, logger: logger, bookingCreatedTotal: bookingCreatedTotal}
}

// OutboxPayload is stored in the outbox for the poller to publish to Kafka.
type OutboxPayload struct {
	SagaID        string   `json:"saga_id"`
	EventID       string   `json:"event_id"`
	CorrelationID string   `json:"correlation_id"`
	BookingID     string   `json:"booking_id"`
	FlightID      string   `json:"flight_id"`
	UserID        string   `json:"user_id"`
	PassengerIDs  []string `json:"passenger_ids"`
}

func (s *Server) CreateBooking(ctx context.Context, req *bookingv1.CreateBookingRequest) (*bookingv1.CreateBookingResponse, error) {
	sagaID := uuid.New().String()
	eventID := uuid.New().String()
	correlationID := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("correlation-id"); len(v) > 0 {
			correlationID = v[0]
		}
	}

	tx, err := s.repo.BeginTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	bookingID, err := s.repo.CreateBookingTx(ctx, tx, req.FlightId, req.UserId, sagaID)
	if err != nil {
		return nil, err
	}

	payload := OutboxPayload{
		SagaID:        sagaID,
		EventID:       eventID,
		CorrelationID: correlationID,
		BookingID:     bookingID,
		FlightID:      req.FlightId,
		UserID:        req.UserId,
		PassengerIDs:  req.PassengerNames,
	}
	if err := s.outboxStore.Add(ctx, tx, "booking", bookingID, "BookingStarted", payload); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if s.bookingCreatedTotal != nil {
		s.bookingCreatedTotal.Inc()
	}

	s.logger.WithField("saga_id", sagaID).WithField("booking_id", bookingID).Info("BookingStarted written to outbox")
	return &bookingv1.CreateBookingResponse{
		BookingId: bookingID,
		SagaId:    sagaID,
		Status:    "PENDING",
		Message:   "Booking started",
	}, nil
}

func (s *Server) GetBooking(ctx context.Context, req *bookingv1.GetBookingRequest) (*bookingv1.GetBookingResponse, error) {
	row, err := s.repo.GetBooking(ctx, req.BookingId)
	if err != nil || row == nil {
		return &bookingv1.GetBookingResponse{}, nil
	}
	return &bookingv1.GetBookingResponse{
		BookingId: row.ID,
		FlightId:  row.FlightID,
		UserId:    row.UserID,
		Status:    row.Status,
		SeatId:    row.SeatID,
		SagaId:    row.SagaID,
	}, nil
}
