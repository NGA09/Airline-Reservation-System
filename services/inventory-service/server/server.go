package server

import (
	"context"

	"github.com/sirupsen/logrus"

	"airline-booking/api-proto/inventory/v1"
	"airline-booking/services/inventory-service/repository"
)

type Server struct {
	inventoryv1.UnimplementedInventoryServiceServer
	repo   *repository.Repository
	logger *logrus.Entry
}

func New(repo *repository.Repository, logger *logrus.Entry) *Server {
	return &Server{repo: repo, logger: logger}
}

func (s *Server) GetSeatAvailability(ctx context.Context, req *inventoryv1.GetSeatAvailabilityRequest) (*inventoryv1.GetSeatAvailabilityResponse, error) {
	rows, err := s.repo.GetSeatsByFlight(ctx, req.FlightId)
	if err != nil {
		return nil, err
	}
	seats := make([]*inventoryv1.Seat, 0, len(rows))
	for _, r := range rows {
		seats = append(seats, &inventoryv1.Seat{
			Id:       r.ID,
			FlightId: r.FlightID,
			Number:   r.Number,
			State:    r.State,
		})
	}
	return &inventoryv1.GetSeatAvailabilityResponse{Seats: seats}, nil
}

func (s *Server) ReserveSeat(ctx context.Context, req *inventoryv1.ReserveSeatRequest) (*inventoryv1.ReserveSeatResponse, error) {
	seatID := req.SeatId
	if seatID == "" {
		var err error
		seatID, err = s.repo.GetOneAvailableSeat(ctx, req.FlightId)
		if err != nil {
			return &inventoryv1.ReserveSeatResponse{Success: false, Message: "no seat available"}, nil
		}
	}
	ok, err := s.repo.ReserveSeat(ctx, req.FlightId, seatID, req.SagaId, req.BookingId)
	if err != nil {
		return nil, err
	}
	if !ok {
		return &inventoryv1.ReserveSeatResponse{Success: false, Message: "seat not available", SeatId: seatID}, nil
	}
	return &inventoryv1.ReserveSeatResponse{Success: true, SeatId: seatID}, nil
}

func (s *Server) ReleaseSeat(ctx context.Context, req *inventoryv1.ReleaseSeatRequest) (*inventoryv1.ReleaseSeatResponse, error) {
	// If seat_id not provided, we need to look up by saga_id - for now require seat_id from event
	ok, err := s.repo.ReleaseSeat(ctx, req.FlightId, req.SeatId, req.SagaId)
	if err != nil {
		return nil, err
	}
	if !ok {
		return &inventoryv1.ReleaseSeatResponse{Success: false, Message: "seat not found or already released"}, nil
	}
	return &inventoryv1.ReleaseSeatResponse{Success: true}, nil
}
